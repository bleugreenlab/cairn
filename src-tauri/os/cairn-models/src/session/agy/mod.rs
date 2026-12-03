//! Antigravity's CLI (`agy`) as an agent session: Google's unmodified binary,
//! pinned and checksum-verified by the managed-tool mechanism
//! ([`crate::managed::agy::AGY`]), in headless stream-json mode. It runs under
//! Cairn's private agy home ([`crate::interface::session::AgyHome`]), signed
//! in by the operator in an interactive `agy` Cairn opens on that same home.
//! Cairn supplies the instructions (as a custom agent's body, see [`launch`]),
//! the messages, and its MCP server; agy runs its own agent loop and makes its
//! own model calls. Cairn never reads, copies, or refreshes agy's credentials
//! and never calls Google's endpoints.
//!
//! [`AgyCli`] opens a session: [`launch`] is what its process is started
//! with, [`AgyControl`] is the one writer to its stdin, and
//! [`AgyEventMapper`] reads its stdout. The wire both speak is
//! `cairn-llm-wire`'s `agy_stream`.
//!
//! How this session differs from a Claude or Codex one, each measured on agy
//! 1.5.21 (`docs/backends.md`, "Antigravity"):
//!
//! - A message written while a turn runs is delivered at the next turn
//!   boundary, not into the running turn.
//! - The only interrupt is SIGINT, and the process exits after reporting the
//!   turn cancelled ([`InterruptDisposition::ProcessExits`]).
//! - Only a completed turn leaves the process fit for another. Any other end
//!   retires it: its control refuses input, and the conversation continues in
//!   a new process resumed by its id.
//! - The wire has no author field. A message that is not the operator's is
//!   labelled in its text ([`RELAYED_LABEL`]); that is a label the model reads,
//!   not a separate role.

pub mod events;
pub mod launch;

use std::io::Write;
use std::sync::{Arc, Mutex};

use cairn_platform::services::process::SpawnConfig;

pub use events::AgyEventMapper;
pub use launch::AgyStart;

use crate::interface::session::{
    InputAuthor, InterruptCause, InterruptDisposition, LaunchedSession, PlacedFile, ProcessHandle,
    ProviderSpec, SessionControl, SessionError, SessionEvents, SessionFacts, SessionHost,
    SessionInput, SessionProvider, SessionSpec,
};
use crate::wire::agy_stream::user_message;
use crate::wire::MessageContent;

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
/// Whether agy 1.5.21 reads any of them is unmeasured; removing them makes
/// the one account a session can use the one the operator signed in to.
pub const FOREIGN_IDENTITY_ENV: [&str; 5] = [
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GOOGLE_CLOUD_PROJECT",
];

/// What a session's control and its event mapper both know about the
/// process's turns.
#[derive(Debug, Default)]
pub(crate) struct TurnLedger {
    /// Messages written whole to stdin. Each is a turn the process owes a
    /// result for: a message written mid-turn is queued, not merged.
    written: u64,
    /// Turns given their end, from a result or from the end of the stream.
    settled: u64,
    /// The interrupt Cairn asked for and has not yet seen answered.
    interrupt: Option<InterruptCause>,
    /// Why the process takes no more input, once it does not.
    retired: Option<String>,
}

/// Everything one launch is, before anything is placed or started.
#[derive(Debug)]
pub struct AgyLaunch {
    pub config: SpawnConfig,
    /// The agent definition and the MCP config, written into the residence.
    pub files: Vec<PlacedFile>,
    /// The private agy home the process runs with as `HOME`.
    pub home: String,
    pub start: AgyStart,
    pub model: String,
    /// The attached MCP servers' names.
    pub servers: Vec<String>,
}

/// Opens Antigravity sessions.
#[derive(Debug, Clone, Copy, Default)]
pub struct AgyCli;

impl AgyCli {
    /// The launch `spec` asks for, with the CLI at `cli_path`, or why it is
    /// refused. Refused rather than approximated: a fork, a tool-free or
    /// schema-constrained session, an effort setting, a credential from Cairn,
    /// an unselected model.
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
        if spec.effort.is_some() {
            return Err(SessionError::Setup(
                "Antigravity takes no effort setting; the selected model slug names its level"
                    .to_string(),
            ));
        }
        if !spec.secrets.is_empty() {
            return Err(SessionError::Setup(
                "Cairn gives Antigravity no credential: it runs only as the operator's own sign-in"
                    .to_string(),
            ));
        }
        let start = AgyStart::from_session(&spec.start)?;
        let model = launch::selected_model(spec.model.as_deref())?;
        if agy.home.private.trim().is_empty() {
            return Err(SessionError::Setup(
                "An Antigravity session needs Cairn's private agy home, and none was given"
                    .to_string(),
            ));
        }
        let files =
            launch::residence_files(&spec.cwd, &agy.instructions, servers, &spec.env, &agy.home)?;
        let settings = launch::permission_settings(servers);
        let mut config = SpawnConfig::new(cli_path)
            .args(launch::build_agy_args(&model, &start, &settings))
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
            servers: servers.iter().map(|server| server.name.clone()).collect(),
        })
    }
}

impl SessionProvider for AgyCli {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        let ProviderSpec::Agy(agy) = &spec.provider else {
            return Err(SessionError::Setup(
                "the Antigravity CLI opens only Antigravity sessions".to_string(),
            ));
        };
        let cli_path = host.resolve_agy()?;
        let launch = Self::plan(&cli_path, &spec)?;
        host.prepare_agy(&launch.home, &spec.cwd)?;
        for file in &launch.files {
            host.place_file(&file.dir, &file.name, file.contents.as_bytes())
                .map_err(SessionError::Setup)?;
        }
        log::debug!(
            "AgyCli: spawning {cli_path} ({:?}) in {}",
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
        let ledger = Arc::new(Mutex::new(TurnLedger::default()));
        let mapper = AgyEventMapper::new(
            &launch.start,
            launch.servers,
            agy.usage_baseline,
            ledger.clone(),
        );
        let backend_session_id = match &launch.start {
            AgyStart::Resume { conversation_id } => Some(conversation_id.clone()),
            // agy mints a new conversation's id and reports it in `init`.
            AgyStart::New => None,
        };
        Ok(LaunchedSession {
            control: Box::new(AgyControl::new(stdin, process.clone(), ledger)),
            events: SessionEvents::AgyStream {
                stdout,
                stderr,
                mapper: Box::new(mapper),
            },
            process,
            facts: SessionFacts {
                provider: AGY_PROVIDER.to_string(),
                backend_session_id,
                account_id: spec.account_id.clone(),
                host: host.name().to_string(),
                model: Some(launch.model),
            },
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl SessionEvents {
    /// A recorded agy process's streams, read as a session opened as `start`
    /// to which `written` messages were sent. For a session runtime's tests,
    /// which replay what a real process printed.
    pub fn agy_replay(
        stdout: Box<dyn std::io::BufRead + Send>,
        stderr: Option<Box<dyn std::io::BufRead + Send>>,
        start: &AgyStart,
        written: u64,
    ) -> Self {
        let ledger = Arc::new(Mutex::new(TurnLedger {
            written,
            ..TurnLedger::default()
        }));
        Self::AgyStream {
            stdout,
            stderr,
            mapper: Box::new(AgyEventMapper::new(
                start,
                vec!["cairn".to_string()],
                None,
                ledger,
            )),
        }
    }
}

/// Writes user messages to an agy process's stdin and signals it.
pub struct AgyControl {
    stdin: Box<dyn Write + Send>,
    process: ProcessHandle,
    ledger: Arc<Mutex<TurnLedger>>,
}

impl AgyControl {
    pub(crate) fn new(
        stdin: Box<dyn Write + Send>,
        process: ProcessHandle,
        ledger: Arc<Mutex<TurnLedger>>,
    ) -> Self {
        Self {
            stdin,
            process,
            ledger,
        }
    }

    /// Write one message. It counts as written, owed a turn, only once the
    /// whole line reached the pipe; a failed write leaves it unsent for the
    /// caller to keep. A written message is not proof the model read it.
    fn write(&mut self, content: &MessageContent, author: InputAuthor) -> Result<(), String> {
        if let Some(why) = &self.ledger().retired {
            return Err(format!(
                "This Antigravity process takes no more messages ({why}); the conversation continues in a new process resumed by its id"
            ));
        }
        if !content.images.is_empty() {
            return Err(crate::wire::agy_stream::UnsupportedInput("an image").to_string());
        }
        let text = match author {
            InputAuthor::Operator => content.text.clone(),
            InputAuthor::Cairn => format!("{RELAYED_LABEL}\n\n{}", content.text),
        };
        let line = user_message(&text).map_err(|error| error.to_string())?;
        self.stdin
            .write_all(line.as_bytes())
            .and_then(|()| self.stdin.flush())
            .map_err(|error| format!("Failed to write to Antigravity's stdin: {error}"))?;
        self.ledger().written += 1;
        Ok(())
    }

    fn ledger(&self) -> std::sync::MutexGuard<'_, TurnLedger> {
        self.ledger.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl SessionControl for AgyControl {
    fn open_turn(&mut self, content: &MessageContent, author: InputAuthor) -> Result<(), String> {
        self.write(content, author)
    }

    fn send(&mut self, input: &SessionInput<'_>) -> Result<(), String> {
        if input.parent_tool_use_id.is_some() {
            return Err(
                "Antigravity's stream has no sub-agent messages; a message goes to the conversation"
                    .to_string(),
            );
        }
        self.write(input.content, input.author)
    }

    /// SIGINT, the CLI's only interrupt (`control_request` is refused). The
    /// cause is kept for the turn's end to name; the cancelled result, or the
    /// process's exit, is the acknowledgement. With no turn owed, there is
    /// nothing to stop and the process is left as it is.
    fn interrupt(&mut self, cause: InterruptCause) -> Result<InterruptDisposition, String> {
        {
            let ledger = self.ledger();
            if ledger.written == ledger.settled {
                return Ok(InterruptDisposition::SessionStays);
            }
        }
        let mut process = self.process.lock().unwrap_or_else(|e| e.into_inner());
        let child = process
            .as_mut()
            .ok_or_else(|| "The Antigravity process is already gone".to_string())?;
        child
            .interrupt()
            .map_err(|error| format!("Failed to interrupt Antigravity: {error}"))?;
        self.ledger().interrupt = Some(cause);
        Ok(InterruptDisposition::ProcessExits)
    }

    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Err(
            "Antigravity takes its model at launch; a change applies to the next process"
                .to_string(),
        )
    }

    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Err(
            "Antigravity's permissions are fixed at launch: the deny rules and Cairn's allow rule"
                .to_string(),
        )
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests;
