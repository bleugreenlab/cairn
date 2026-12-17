//! Antigravity's CLI (`agy`) as an agent session over ACP (`agy acp`):
//! Google's unmodified binary, pinned and checksum-verified by the
//! managed-tool mechanism ([`crate::managed::agy::AGY`]), running one JSON-RPC
//! 2.0 stdio process per Cairn session inside the session's residence directory.
//!
//! Cairn supplies the instructions (as the custom agent `cairn-session` with
//! `tools: []`, see [`launch`]), the messages, and its MCP server in
//! `.agents/mcp_config.json`; agy runs its own agent loop and makes its own
//! model calls. Cairn never reads, copies, or refreshes agy's credentials and
//! never calls Google's endpoints.
//!
//! Measured properties of `agy acp` (1.5.23):
//!
//! - **Cold-start cancelled warm-up**: `agy` spawns `.agents/mcp_config.json`
//!   servers lazily when the first `session/prompt` arrives. On every cold
//!   process (`New`, `Resume`, `Fork`), [`AgyControl::open_turn`] suppresses
//!   `session/update` notifications, sends a `.` warm-up prompt, waits under
//!   a `10 s` ceiling for every attached server's tools-listed readiness file
//!   ([`launch::tools_listed_files`]) plus `200 ms`, sends `session/cancel`,
//!   waits for it to settle, and only then sends Turn 1. Turn 1 never starts
//!   without Cairn's tools.
//! - **Warm soft-cancel**: [`AgyControl::interrupt`] sends `session/cancel` and
//!   returns [`InterruptDisposition::SessionStays`]. The process stays warm for
//!   subsequent turns.
//! - **Live streaming & exact context**: `agent_thought_chunk`,
//!   `agent_message_chunk`, `tool_call`/`tool_call_update`, and `usage_update`
//!   stream live; `session/prompt` `result.usage` is per-turn.
//! - **Image prompt blocks** (1.5.30 onward): `initialize` advertises
//!   `agentCapabilities.promptCapabilities.image`. Each process records it,
//!   and while it is true a stored image travels as an ACP `image` block
//!   after the text, its address still in the text; otherwise the address
//!   alone, for the agent to read through Cairn's MCP.

pub mod client;
pub mod events;
pub mod launch;

use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use cairn_platform::services::process::SpawnConfig;
use crossbeam_channel::{unbounded, RecvTimeoutError};
use serde_json::json;

pub use client::RecordedPermission;
pub use events::AgyEventMapper;
pub use launch::AgyStart;

use client::{AcpClient, AcpRpcError, TurnState};
use events::MISSING_CONVERSATION_NOTE;

use crate::interface::session::{
    InputAuthor, InterruptCause, InterruptDisposition, LaunchedSession, PlacedFile, ProcessHandle,
    ProviderSpec, SessionControl, SessionError, SessionEvents, SessionFacts, SessionHost,
    SessionInput, SessionProvider, SessionSpec,
};
use crate::session::events::SessionEvent;
use crate::wire::agy_acp::{
    classify_refusal, initialize_params, parse_session_open_result, prompt_accepts_images,
    session_fork_params, session_new_params, session_prompt_params, session_resume_params,
    set_config_option_params,
};
use crate::wire::{MessageContent, MessageImage};

/// The provider key an Antigravity session's facts carry.
pub const AGY_PROVIDER: &str = crate::types::catalog::AGY_BACKEND_KEY;

/// The first line of every message Cairn sends that is not the operator's
/// own words: a peer's message, a notice, text Cairn composed.
pub const RELAYED_LABEL: &str = "[Relayed by Cairn: not written by the operator]";

/// The environment every agy process Cairn starts carries, set after any
/// launch overlay so nothing can replace it. agy updates its own binary in
/// place unless the updater is off, and only the literal `true` turns it off
/// (`1` does not: google-antigravity/antigravity-cli#1046). The managed
/// release must stay the pinned, checksum-verified bytes.
pub const AGY_LAUNCH_ENV: &[(&str, &str)] = &[("AGY_CLI_DISABLE_AUTO_UPDATE", "true")];

/// Variables that could hand agy an identity other than the operator's own
/// sign-in, removed from every launch whatever Cairn's environment holds.
pub const FOREIGN_IDENTITY_ENV: [&str; 5] = [
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GOOGLE_CLOUD_PROJECT",
];

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const WARMUP_SETTLE_DELAY: Duration = Duration::from_millis(200);
/// How long a cold start waits for every attached server's tools-listed
/// readiness file. The signal is a local file, so the daemon is not in the
/// path: this covers agy spawning its MCP servers and their first
/// `tools/list`, about 200 ms measured, with room for a machine loaded at
/// boot, when every resumed session spawns its servers at once.
const WARMUP_CEILING: Duration = Duration::from_secs(10);
/// How often the warm-up looks for the readiness files.
const TOOLS_LISTED_POLL: Duration = Duration::from_millis(20);
const WARMUP_CANCEL_GRACE: Duration = Duration::from_millis(250);
const CANCEL_SETTLE_WAIT: Duration = Duration::from_secs(5);
/// How long a failed handshake waits for the process it killed to be reaped.
const REAP_BOUND: Duration = Duration::from_secs(5);

/// Everything one launch is, before anything is placed or started.
#[derive(Debug)]
pub struct AgyLaunch {
    pub config: SpawnConfig,
    /// The agent definition and the MCP config, written into the residence.
    pub files: Vec<PlacedFile>,
    /// The private agy home the process runs with as `HOME`.
    pub home: String,
    pub start: AgyStart,
    /// Base ACP model id (e.g. `gemini-4-neon`).
    pub model: String,
    /// Optional ACP `thought_level` (e.g. `high`).
    pub effort: Option<String>,
    /// The attached MCP servers' names.
    pub servers: Vec<String>,
    /// The readiness file each attached server writes once it has answered
    /// `tools/list` for this launch ([`launch::tools_listed_files`]).
    pub tools_listed: Vec<PathBuf>,
}

/// Opens Antigravity ACP sessions.
#[derive(Debug, Clone, Copy, Default)]
pub struct AgyCli;

impl AgyCli {
    /// Plan the launch `spec` asks for, with the CLI at `cli_path`, or why it
    /// is refused. Refused rather than approximated: a tool-free or
    /// schema-constrained session, a credential from Cairn, an unselected or
    /// malformed model, or an unsupported effort level.
    pub fn plan(cli_path: &str, spec: &SessionSpec) -> Result<AgyLaunch, SessionError> {
        let ProviderSpec::Agy(agy) = &spec.provider else {
            return Err(SessionError::Setup(
                "the Antigravity CLI opens only Antigravity sessions".to_string(),
            ));
        };
        let Some(servers) = &spec.mcp else {
            return Err(SessionError::Setup(
                "Antigravity runs only as an agent session with Cairn's tools; it serves no tool-free session"
                    .to_string(),
            ));
        };
        if spec.output_schema.is_some() {
            return Err(SessionError::Setup(
                "Antigravity cannot constrain a session's output to a schema".to_string(),
            ));
        }
        if !spec.secrets.is_empty() {
            return Err(SessionError::Setup(
                "Cairn gives Antigravity no credential: it runs only as the operator's own sign-in"
                    .to_string(),
            ));
        }
        let start = AgyStart::from_session(&spec.start)?;
        let (model, effort) =
            launch::resolve_acp_model(spec.model.as_deref(), spec.effort.as_deref())?;
        if agy.home.private.trim().is_empty() {
            return Err(SessionError::Setup(
                "An Antigravity session needs Cairn's private agy home, and none was given"
                    .to_string(),
            ));
        }
        let launch_id = uuid::Uuid::new_v4().simple().to_string();
        let tools_listed = launch::tools_listed_files(&spec.cwd, &launch_id, servers);
        let files = launch::residence_files(
            &spec.cwd,
            &agy.instructions,
            servers,
            &spec.env,
            &agy.home,
            &tools_listed,
        )?;
        let mut config = SpawnConfig::new(cli_path)
            .args(launch::build_acp_args())
            .cwd(&spec.cwd)
            .stdin(true);
        for (name, value) in &spec.env {
            config = config.env(name, value);
        }
        // Set after the launch environment so nothing can point agy back at
        // the operator's personal home.
        config = config.env("HOME", &agy.home.private);
        for (name, value) in AGY_LAUNCH_ENV {
            config = config.env(name, value);
        }
        for name in FOREIGN_IDENTITY_ENV {
            config = config.env_remove(name);
        }
        Ok(AgyLaunch {
            config,
            files,
            home: agy.home.private.clone(),
            start,
            model,
            effort,
            servers: servers.iter().map(|server| server.name.clone()).collect(),
            tools_listed: tools_listed.into_values().collect(),
        })
    }
}

/// Kill the process a failed handshake started, and answer whether it was
/// reaped.
fn kill_child(process: &ProcessHandle) -> bool {
    let Ok(mut guard) = process.lock() else {
        return false;
    };
    guard.take().is_some_and(|mut child| {
        cairn_platform::services::process::kill_and_reap(child.as_mut(), REAP_BOUND)
    })
}

fn classify_open_error(
    open_method: &str,
    start: &AgyStart,
    error: AcpRpcError,
    stderr_tail: &str,
    process_reaped: bool,
) -> SessionError {
    match error {
        AcpRpcError::Rpc(rpc_err) => {
            log::warn!("agy acp: {open_method} JSON-RPC error; raw={}", rpc_err.raw);
            if let Some((refusal, evidence)) = rpc_err.refusal_evidence() {
                return SessionError::ProviderRefused { refusal, evidence };
            }
            if let Some(refusal) = classify_refusal(stderr_tail) {
                return SessionError::ProviderRefused {
                    refusal,
                    evidence: stderr_tail.to_string(),
                };
            }
            let lower = rpc_err.message.to_ascii_lowercase();
            if matches!(start, AgyStart::Resume { .. })
                && (lower.contains("failed to read session")
                    || lower.contains("session not found")
                    || lower.contains("not found"))
            {
                return SessionError::Protocol(format!(
                    "{}\n\n{MISSING_CONVERSATION_NOTE}",
                    rpc_err.message
                ));
            }
            SessionError::Protocol(format!("Antigravity {open_method} failed: {rpc_err}"))
        }
        other => {
            if let Some(refusal) = classify_refusal(stderr_tail) {
                return SessionError::ProviderRefused {
                    refusal,
                    evidence: stderr_tail.to_string(),
                };
            }
            match other {
                AcpRpcError::Timeout(text) => SessionError::HandshakeTimeout {
                    text,
                    process_reaped,
                },
                other => SessionError::Protocol(other.to_string()),
            }
        }
    }
}

impl SessionProvider for AgyCli {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        if !matches!(spec.provider, ProviderSpec::Agy(_)) {
            return Err(SessionError::Setup(
                "the Antigravity CLI opens only Antigravity sessions".to_string(),
            ));
        }
        let cli_path = host.resolve_agy()?;
        let launch = Self::plan(&cli_path, &spec)?;
        host.prepare_agy(&launch.home, &spec.cwd)?;
        for file in &launch.files {
            host.place_file(&file.dir, &file.name, file.contents.as_bytes())
                .map_err(SessionError::Setup)?;
        }
        log::debug!(
            "AgyCli: spawning {cli_path} acp ({:?}) in {}",
            launch.start,
            spec.cwd
        );
        let mut child = host.spawn(launch.config).map_err(SessionError::Spawn)?;
        let stdout = child
            .take_stdout()
            .ok_or_else(|| SessionError::Protocol("Failed to capture stdout".to_string()))?;
        let stderr = child.take_stderr();
        let stdin = child
            .take_stdin()
            .ok_or_else(|| SessionError::Protocol("Failed to capture stdin".to_string()))?;

        let process: ProcessHandle = Arc::new(Mutex::new(Some(child)));
        let turn_state = Arc::new(Mutex::new(TurnState::default()));
        let turn_settle_cv = Arc::new(Condvar::new());
        let (event_tx, event_rx) = unbounded();

        let client = AcpClient::start(
            stdin,
            stdout,
            stderr,
            launch.servers.clone(),
            event_tx.clone(),
            Arc::clone(&turn_state),
            Arc::clone(&turn_settle_cv),
        );

        // 1. initialize, read afresh on every process: a pin bump can change
        // what agy advertises.
        let prompt_images = match client.request(
            "initialize",
            initialize_params(env!("CARGO_PKG_VERSION")),
            HANDSHAKE_TIMEOUT,
        ) {
            Ok(result) => prompt_accepts_images(&result),
            Err(err) => {
                let stderr_tail = client.stderr_text();
                client.close_stdin();
                let reaped = kill_child(&process);
                return Err(classify_open_error(
                    "initialize",
                    &launch.start,
                    err,
                    &stderr_tail,
                    reaped,
                ));
            }
        };

        // 2. session/new, session/resume, or session/fork
        let (open_method, open_params) = match &launch.start {
            AgyStart::New => ("session/new", session_new_params(&spec.cwd)),
            AgyStart::Resume { conversation_id } => (
                "session/resume",
                session_resume_params(conversation_id, &spec.cwd),
            ),
            AgyStart::Fork {
                source_conversation_id,
            } => (
                "session/fork",
                session_fork_params(source_conversation_id, &spec.cwd),
            ),
        };
        let open_value = match client.request(open_method, open_params, HANDSHAKE_TIMEOUT) {
            Ok(value) => value,
            Err(err) => {
                let stderr_tail = client.stderr_text();
                client.close_stdin();
                let reaped = kill_child(&process);
                return Err(classify_open_error(
                    open_method,
                    &launch.start,
                    err,
                    &stderr_tail,
                    reaped,
                ));
            }
        };
        let opened = match parse_session_open_result(open_value) {
            Ok(opened) => opened,
            Err(err) => {
                client.close_stdin();
                kill_child(&process);
                return Err(SessionError::Protocol(err));
            }
        };
        let session_id = opened.session_id;
        if let AgyStart::Resume { conversation_id } = &launch.start {
            if session_id != *conversation_id {
                client.close_stdin();
                kill_child(&process);
                return Err(SessionError::Protocol(format!(
                    "Antigravity session/resume returned session {session_id:?}, expected {conversation_id:?}"
                )));
            }
        }
        turn_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session_id = Some(session_id.clone());

        // 3. Configure mode, model, and thought_level via session/set_config_option.
        let mut config_steps: Vec<(&str, &str)> =
            vec![("mode", "default"), ("model", launch.model.as_str())];
        if let Some(level) = launch.effort.as_deref() {
            config_steps.push(("thought_level", level));
        }
        for (config_id, value) in config_steps {
            if let Err(err) = client.request(
                "session/set_config_option",
                set_config_option_params(&session_id, config_id, value),
                HANDSHAKE_TIMEOUT,
            ) {
                let stderr_tail = client.stderr_text();
                client.close_stdin();
                let reaped = kill_child(&process);
                return Err(classify_open_error(
                    "session/set_config_option",
                    &launch.start,
                    err,
                    &stderr_tail,
                    reaped,
                ));
            }
        }

        let _ = event_tx.send(SessionEvent::SubscriptionTier {
            provider: AGY_PROVIDER.to_string(),
            id: opened.tier.as_ref().map(|tier| tier.id.clone()),
            name: opened.tier.map(|tier| tier.name),
        });

        // 4. Emit Started event into the session's event channel.
        let _ = event_tx.send(SessionEvent::Started {
            backend_session_id: Some(session_id.clone()),
            model: Some(launch.model.clone()),
        });

        let stderr_tail = client.stderr_tail();
        Ok(LaunchedSession {
            control: Box::new(AgyControl::new(
                client,
                session_id.clone(),
                launch.tools_listed,
                prompt_images,
                turn_state,
                turn_settle_cv,
            )),
            events: SessionEvents::AgyAcp {
                events: event_rx,
                stderr_tail,
            },
            process,
            facts: SessionFacts {
                provider: AGY_PROVIDER.to_string(),
                backend_session_id: Some(session_id),
                account_id: None,
                host: host.name().to_string(),
                model: Some(launch.model),
            },
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl SessionEvents {
    /// Replay a sequence of [`SessionEvent`]s as an Antigravity ACP stream,
    /// closing cleanly once drained.
    pub fn agy_replay(events: Vec<SessionEvent>) -> Self {
        let (tx, rx) = unbounded();
        for event in events {
            let _ = tx.send(event);
        }
        drop(tx);
        Self::AgyAcp {
            events: rx,
            stderr_tail: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

/// Drives one live `agy acp` process via JSON-RPC over stdio.
pub struct AgyControl {
    client: Arc<AcpClient>,
    session_id: String,
    /// The readiness files the cold-start warm-up waits for. agy runs only on
    /// the operator's own machine (`SessionHost::resolve_agy`), so they are
    /// local paths.
    tools_listed: Vec<PathBuf>,
    /// Whether this process's `initialize` advertised image prompt blocks.
    prompt_images: bool,
    warmed_up: bool,
    warmup_settle_delay: Duration,
    warmup_ceiling: Duration,
    turn_state: Arc<Mutex<TurnState>>,
    turn_settle_cv: Arc<Condvar>,
}

/// One prompt as agy receives it: the text, then the images sent as blocks.
struct AgyPrompt<'a> {
    text: String,
    images: &'a [MessageImage],
}

impl AgyControl {
    pub(crate) fn new(
        client: Arc<AcpClient>,
        session_id: String,
        tools_listed: Vec<PathBuf>,
        prompt_images: bool,
        turn_state: Arc<Mutex<TurnState>>,
        turn_settle_cv: Arc<Condvar>,
    ) -> Self {
        Self {
            client,
            session_id,
            tools_listed,
            prompt_images,
            warmed_up: false,
            warmup_settle_delay: WARMUP_SETTLE_DELAY,
            warmup_ceiling: WARMUP_CEILING,
            turn_state,
            turn_settle_cv,
        }
    }

    /// Permission requests observed by this session's ACP client (used by
    /// contract and unit tests).
    pub fn recorded_permissions(&self) -> Vec<RecordedPermission> {
        self.client.recorded_permissions()
    }

    #[cfg(test)]
    pub(crate) fn set_warmup_timings(&mut self, settle_delay: Duration, ceiling: Duration) {
        self.warmup_settle_delay = settle_delay;
        self.warmup_ceiling = ceiling;
    }

    /// Whether this process's `initialize` advertised image prompt blocks.
    pub fn prompt_images(&self) -> bool {
        self.prompt_images
    }

    /// The prompt for `content`. Every stored image's address is in the text
    /// whether or not its bytes also travel as a block, so the transcript and
    /// the agent can still name it.
    fn format_prompt(
        content: &MessageContent,
        author: InputAuthor,
        prompt_images: bool,
    ) -> Result<AgyPrompt<'_>, String> {
        let mut text = content.text.clone();
        if !content.images.is_empty() {
            let mut linked: std::collections::HashSet<_> = cairn_uri::scan_stored_images(&text)
                .into_iter()
                .map(|found| found.uri)
                .collect();
            for image in &content.images {
                let uri = image
                    .stored_uri
                    .as_deref()
                    .filter(|uri| {
                        matches!(
                            cairn_uri::parse_uri(uri),
                            Some(cairn_uri::CairnResource::ProjectImage { .. })
                        )
                    })
                    .ok_or("Antigravity ACP attachment has no readable Cairn image address")?;
                if linked.insert(uri.to_owned()) {
                    if !text.is_empty() {
                        text.push_str("\n\n");
                    }
                    text.push_str(uri);
                }
            }
        }
        if text.trim().is_empty() {
            return Err("Antigravity ACP sessions cannot send an empty message".to_string());
        }
        let text = match author {
            InputAuthor::Operator => text,
            InputAuthor::Cairn => format!("{RELAYED_LABEL}\n\n{text}"),
        };
        Ok(AgyPrompt {
            text,
            images: if prompt_images {
                &content.images[..]
            } else {
                &[]
            },
        })
    }

    /// Run the cold-start warm-up for `content` ahead of [`SessionControl::open_turn`],
    /// which then sends the turn without warming again. The warm-up prompt is
    /// cancelled and carries none of the turn's input, so a failure here is
    /// still before the input reached agy; the caller marks that boundary
    /// between the two calls.
    pub fn warm_up(&mut self, content: &MessageContent, author: InputAuthor) -> Result<(), String> {
        Self::format_prompt(content, author, self.prompt_images)?;
        self.run_warmup()
    }

    /// Run the cold-start cancelled `.` warm-up once so `agy` spawns
    /// `.agents/mcp_config.json` servers and completes `tools/list` before
    /// Turn 1's prompt builds its tool list.
    fn run_warmup(&mut self) -> Result<(), String> {
        if self.warmed_up {
            return Ok(());
        }
        self.client.set_in_warmup(true);
        let result = self.run_warmup_inner();
        self.client.set_in_warmup(false);
        if result.is_ok() {
            self.warmed_up = true;
        }
        result
    }

    /// Whether every attached server has written its readiness file.
    fn tools_listed(&self) -> bool {
        self.tools_listed.iter().all(|file| file.exists())
    }

    fn run_warmup_inner(&self) -> Result<(), String> {
        let (warmup_id, warmup_resp_rx) = self.client.start_request(
            "session/prompt",
            session_prompt_params(&self.session_id, ".", &[]),
        )?;
        let deadline = Instant::now() + self.warmup_ceiling;

        // Wait for the readiness files, or for the warm-up prompt to settle
        // first, looking for the files between waits on the prompt.
        let settled_first = loop {
            if self.tools_listed() {
                break None;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                let _ = self
                    .client
                    .notify("session/cancel", json!({ "sessionId": self.session_id }));
                self.client.cancel_pending(warmup_id);
                return Err(format!(
                    "Antigravity cold-start warm-up timed out after {:.1}s waiting for Cairn's MCP tools/list",
                    self.warmup_ceiling.as_secs_f64()
                ));
            }
            match warmup_resp_rx.recv_timeout(TOOLS_LISTED_POLL.min(left)) {
                Ok(resp) => break Some(resp),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return Err("Antigravity exited during cold-start warm-up".to_string());
                }
            }
        };

        if let Some(resp) = settled_first {
            check_warmup_response(resp)?;
            // The warm-up prompt settled before tools/list completed: wait the
            // rest of the ceiling for the files so Turn 1 still sees MCP.
            while !self.tools_listed() {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(
                        "Antigravity cold-start warm-up finished without Cairn's MCP tools/list completing"
                            .to_string(),
                    );
                }
                std::thread::sleep(TOOLS_LISTED_POLL.min(left));
            }
            let settle = self
                .warmup_settle_delay
                .min(deadline.saturating_duration_since(Instant::now()));
            if !settle.is_zero() {
                std::thread::sleep(settle);
            }
            return Ok(());
        }

        // Give agy time to ingest the tools/list response into its registry
        // before cancelling.
        let settle = self
            .warmup_settle_delay
            .min(deadline.saturating_duration_since(Instant::now()));
        match warmup_resp_rx.recv_timeout(settle) {
            Ok(resp) => return check_warmup_response(resp),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                return Err("Antigravity exited during cold-start warm-up".to_string());
            }
        }
        let _ = self
            .client
            .notify("session/cancel", json!({ "sessionId": self.session_id }));
        // Settling a cancel is agy's own work: whatever of the ceiling is left
        // is no reason to tolerate a slower settle than any cancelled turn.
        let cancel_wait = deadline
            .saturating_duration_since(Instant::now())
            .min(CANCEL_SETTLE_WAIT)
            .max(WARMUP_CANCEL_GRACE);
        match warmup_resp_rx.recv_timeout(cancel_wait) {
            Ok(resp) => check_warmup_response(resp),
            Err(RecvTimeoutError::Timeout) => {
                self.client.cancel_pending(warmup_id);
                Err(
                    "Antigravity cold-start warm-up timed out waiting for session/cancel to settle"
                        .to_string(),
                )
            }
            Err(RecvTimeoutError::Disconnected) => {
                Err("Antigravity exited while cancelling cold-start warm-up".to_string())
            }
        }
    }

    /// Wait for any in-flight turn (whether cancelled or running normally) to
    /// settle so ACP never sees two overlapping `session/prompt` calls.
    fn wait_for_in_flight_turn(&self) -> Result<(), String> {
        let mut state = self.turn_state.lock().unwrap_or_else(|e| e.into_inner());
        let mut cancel_deadline: Option<Instant> = None;
        while state.in_flight && state.retired.is_none() {
            if state.interrupt_cause.is_some() {
                let deadline =
                    *cancel_deadline.get_or_insert_with(|| Instant::now() + CANCEL_SETTLE_WAIT);
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(
                        "Timed out waiting for the previous cancelled Antigravity turn to settle"
                            .to_string(),
                    );
                }
                let (next, timeout) = self
                    .turn_settle_cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|e| e.into_inner());
                state = next;
                if timeout.timed_out() && state.in_flight && state.interrupt_cause.is_some() {
                    return Err(
                        "Timed out waiting for the previous cancelled Antigravity turn to settle"
                            .to_string(),
                    );
                }
            } else {
                // An uncancelled turn is still running: hold until its turn
                // boundary rather than overlapping two `session/prompt` calls.
                state = self
                    .turn_settle_cv
                    .wait(state)
                    .unwrap_or_else(|e| e.into_inner());
            }
        }
        Ok(())
    }

    fn dispatch_prompt(&self, content: &MessageContent, author: InputAuthor) -> Result<(), String> {
        let prompt = Self::format_prompt(content, author, self.prompt_images)?;
        let _id = self.client.start_prompt(session_prompt_params(
            &self.session_id,
            &prompt.text,
            prompt.images,
        ))?;
        Ok(())
    }
}

fn check_warmup_response(
    resp: Result<serde_json::Value, crate::wire::agy_acp::JsonRpcError>,
) -> Result<(), String> {
    match resp {
        Ok(_) => Ok(()),
        Err(rpc_err) => {
            log::warn!(
                "agy acp: warm-up session/prompt JSON-RPC error; raw={}",
                rpc_err.raw
            );
            Err(format!("Antigravity warm-up failed: {rpc_err}"))
        }
    }
}

impl SessionControl for AgyControl {
    fn open_turn(&mut self, content: &MessageContent, author: InputAuthor) -> Result<(), String> {
        // Validate input before spending a warm-up cycle.
        Self::format_prompt(content, author, self.prompt_images)?;
        self.run_warmup()?;
        self.dispatch_prompt(content, author)
    }

    fn send(&mut self, input: &SessionInput<'_>) -> Result<(), String> {
        if input.parent_tool_use_id.is_some() {
            return Err(
                "Antigravity's stream has no sub-agent messages; a message goes to the conversation"
                    .to_string(),
            );
        }
        self.wait_for_in_flight_turn()?;
        self.dispatch_prompt(input.content, input.author)
    }

    fn interrupt(&mut self, cause: InterruptCause) -> Result<InterruptDisposition, String> {
        {
            let mut state = self.turn_state.lock().unwrap_or_else(|e| e.into_inner());
            if !state.in_flight {
                return Ok(InterruptDisposition::SessionStays);
            }
            state.interrupt_cause = Some(cause);
        }
        self.client
            .notify("session/cancel", json!({ "sessionId": self.session_id }))?;
        Ok(InterruptDisposition::SessionStays)
    }

    fn set_model(&mut self, model: &str) -> Result<(), String> {
        let (base_model, effort) =
            launch::resolve_acp_model(Some(model), None).map_err(|e| e.to_string())?;
        self.client
            .request(
                "session/set_config_option",
                set_config_option_params(&self.session_id, "model", &base_model),
                HANDSHAKE_TIMEOUT,
            )
            .map_err(|e| format!("Failed to set Antigravity model to {base_model}: {e}"))?;
        if let Some(level) = effort {
            self.client
                .request(
                    "session/set_config_option",
                    set_config_option_params(&self.session_id, "thought_level", &level),
                    HANDSHAKE_TIMEOUT,
                )
                .map_err(|e| format!("Failed to set Antigravity thought_level to {level}: {e}"))?;
        }
        Ok(())
    }

    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Err(
            "Antigravity's permission mode stays at default with Cairn's strict MCP allow-list"
                .to_string(),
        )
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests;
