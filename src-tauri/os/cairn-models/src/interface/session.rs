//! The launch side of the facet: how a model session is opened, driven, and
//! stopped.
//!
//! Three roles, kept apart so a session can move off this machine without the
//! trait changing:
//!
//! - A [`SessionHost`] is *where* the process runs. It spawns, places files,
//!   and resolves a CLI on its machine. Today that is the runner itself; an
//!   executor-hosted worker is another implementation.
//! - A [`SessionProvider`] is *how* a CLI conversation is opened: a new one,
//!   a resume of its own, or a fork of another's ([`SessionStart`]).
//! - A [`SessionControl`] is the only way to write to a live session: its
//!   first turn, later messages, an interrupt, a model or permission change,
//!   a renewed credential, and the answer to a request the session raised.
//!
//! A session never holds its own credentials. Everything secret arrives from
//! the caller in [`SecretEnv`] (or, for Codex, a caller-supplied login) and
//! reaches only the process environment. The facet never resolves an account;
//! [`SessionSpec::account_id`] is a label for the session's facts.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::io::BufRead;
use std::sync::{Arc, Mutex};

use cairn_platform::services::process::{ChildProcess, SpawnConfig};
use serde_json::Value;

pub use super::rewind::{DeliveryReceipt, NativeRewind};
use crate::codex::app_server::AppServerClient;
use crate::codex::thread_router::ThreadRouter;
use crate::session::mcp::McpServers;
use crate::wire::MessageContent;

/// Whether a session starts a new provider conversation, continues its own,
/// continues its own from an earlier point, or forks another's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionStart {
    New {
        session_id: String,
    },
    Resume {
        session_id: String,
        backend_id: String,
    },
    /// Continue the rewound conversation from just before the message being
    /// replaced. Only Claude and Codex open one; every other provider refuses
    /// it, and the caller replaces the message cold instead.
    Rewind {
        session_id: String,
        rewind: NativeRewind,
    },
    Fork {
        session_id: String,
        source_backend_id: String,
    },
}

impl SessionStart {
    pub fn session_id(&self) -> &str {
        match self {
            SessionStart::New { session_id }
            | SessionStart::Resume { session_id, .. }
            | SessionStart::Rewind { session_id, .. }
            | SessionStart::Fork { session_id, .. } => session_id,
        }
    }

    /// The provider conversation this start continues: a resume's, or the
    /// one a rewind cuts back.
    pub fn backend_id(&self) -> Option<&str> {
        match self {
            SessionStart::Resume { backend_id, .. } => Some(backend_id),
            SessionStart::Rewind { rewind, .. } => Some(rewind.conversation_id()),
            _ => None,
        }
    }

    pub fn source_backend_id(&self) -> Option<&str> {
        match self {
            SessionStart::Fork {
                source_backend_id, ..
            } => Some(source_backend_id),
            _ => None,
        }
    }

    /// The provider-side conversation this start replays, if any: a resume
    /// continues its own, a fork replays its source's. A new session replays
    /// nothing.
    pub fn replayed_backend_id(&self) -> Option<&str> {
        self.backend_id().or_else(|| self.source_backend_id())
    }
}

/// Environment values a session must receive but nothing may keep: an MCP
/// credential, an API key, a subscription's credential presentation.
///
/// It has no `Serialize`, and its `Debug` names the variables without their
/// values, so a spec can be logged or put in a panic message without leaking.
/// The values leave only through [`SecretEnv::apply`], into a process's
/// environment, or through a provider that takes one out to hand it over
/// another way (the Claude CLI's OAuth token, on an inherited descriptor).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretEnv(BTreeMap<String, String>);

impl SecretEnv {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.insert(name, value);
        self
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.insert(name.into(), value.into());
    }

    pub fn extend(&mut self, other: SecretEnv) {
        self.0.extend(other.0);
    }

    /// Take `name` out, for a launch that delivers it some way other than the
    /// environment.
    pub fn remove(&mut self, name: &str) -> Option<String> {
        self.0.remove(name)
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether any value equals `value`. For tests that prove a secret did not
    /// travel somewhere it should not.
    pub fn contains_value(&self, value: &str) -> bool {
        self.0.values().any(|candidate| candidate == value)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// Put every value into the process environment `config` will spawn with.
    pub fn apply(&self, mut config: SpawnConfig) -> SpawnConfig {
        for (name, value) in &self.0 {
            config = config.env(name, value);
        }
        config
    }
}

impl fmt::Debug for SecretEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|name| (name, "<redacted>")))
            .finish()
    }
}

/// One secret value, with the same discipline as [`SecretEnv`]: no
/// `Serialize`, a redacted `Debug`, and a single way out.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret<T>(T);

impl<T> Secret<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    /// The value, for the one place that presents it.
    pub fn expose(&self) -> &T {
        &self.0
    }
}

impl<T> fmt::Debug for Secret<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// How much a session may do without asking. Enforcement is Cairn's own (the
/// verb handlers' fence); each provider only translates this into its CLI's
/// flags or protocol fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalMode {
    Allow,
    Ask,
    Deny,
}

/// A file the host places before the process starts. Its contents travel
/// with the spec because the process need not share a filesystem with the
/// caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacedFile {
    pub dir: String,
    pub name: String,
    pub contents: String,
}

/// Everything a provider needs to open one session.
#[derive(Debug)]
pub struct SessionSpec {
    pub start: SessionStart,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub approval: ApprovalMode,
    /// Constrain the final output to this JSON Schema, natively.
    pub output_schema: Option<Value>,
    pub cwd: String,
    /// Non-secret environment: run identity, home URI, git identity.
    pub env: BTreeMap<String, String>,
    /// The MCP servers the session is given, built by the caller. Cairn gives
    /// its own `cairn` server; a host outside Cairn gives its own, and need not
    /// include `cairn` at all.
    ///
    /// `None` is a tool-free session: no server and nothing in their place,
    /// and nothing saved to resume. Claude gets an empty strict MCP config and
    /// `--no-session-persistence`, and, like every Claude launch, no built-in
    /// tools (`--tools ""`); a Codex thread is started ephemeral, read-only, with no environment, and
    /// with every server its app-server process was started with disabled for
    /// that thread. Only a new session can be tool-free.
    pub mcp: Option<McpServers>,
    /// The caller's secrets: the MCP credentials an [`McpServers`] entry names,
    /// an API key, a subscription's credential presentation. Never rendered
    /// into a server config.
    pub secrets: SecretEnv,
    /// The account the caller chose, recorded in the session's facts. Never
    /// used to fetch a credential.
    pub account_id: Option<String>,
    pub provider: ProviderSpec,
}

/// One-shot readiness signal fired when Cairn's own `cairn-cmd mcp` finishes
/// answering `tools/list` for a launched session.
///
/// Used by `agy acp`'s cold-start cancelled warm-up so `open_turn` can wait on
/// `tools/list` completion alongside the warm-up `session/prompt` response and a
/// hard ceiling without polling.
#[derive(Debug, Default)]
pub struct McpReadySignal {
    state: std::sync::Mutex<McpReadyState>,
}

#[derive(Debug, Default)]
struct McpReadyState {
    ready: bool,
    waiters: Vec<crossbeam_channel::Sender<()>>,
}

impl McpReadySignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark `tools/list` as answered and wake every subscribed waiter.
    /// Idempotent.
    pub fn signal(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.ready = true;
        for tx in state.waiters.drain(..) {
            let _ = tx.send(());
        }
    }

    pub fn is_ready(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .ready
    }

    /// Subscribe to readiness. If [`Self::signal`] has already fired, the
    /// returned receiver is immediately ready.
    pub fn subscribe(&self) -> crossbeam_channel::Receiver<()> {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.ready {
            let _ = tx.send(());
        } else {
            state.waiters.push(tx);
        }
        rx
    }
}

/// What only one provider needs.
#[derive(Debug)]
pub enum ProviderSpec {
    Claude(ClaudeSpec),
    Codex(CodexSpec),
    Agy(AgySpec),
}

/// An Antigravity (`agy`) session: see `crate::session::agy`. The session's
/// `cwd` is its residence, where the rules file and MCP config are written, so
/// it must be Cairn's own scratch directory and never a checkout.
#[derive(Debug, Clone)]
pub struct AgySpec {
    /// The whole assembled instructions, written as the body of the custom
    /// agent the process runs (`session::agy::launch::AGENT_NAME`).
    pub instructions: String,
    /// Where the process keeps its configuration and conversations, apart
    /// from the operator's own agy.
    pub home: AgyHome,
    /// Signalled when Cairn's `cairn-cmd mcp` finishes answering `tools/list`
    /// for this launch, waking the cold-start cancelled warm-up.
    pub mcp_ready: Arc<McpReadySignal>,
}

/// The homes an Antigravity launch spans. agy runs with `HOME` set to
/// `private`, a root it shares with no other agy, so the operator's personal
/// rules, skills, settings and MCP servers never load into a session. agy
/// alone owns its sign-in (on macOS, in the login keychain the private home
/// links to); Cairn never reads, copies or moves it. Cairn's MCP server, which agy launches and so would inherit the private
/// `HOME`, is given `runner_home` and `cairn_home` back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyHome {
    /// `cairn_common::paths::agy_home()` on the host that runs agy.
    pub private: String,
    /// The runner's own `HOME`.
    pub runner_home: String,
    /// The runner's resolved Cairn home (`CAIRN_HOME`).
    pub cairn_home: String,
}

pub struct CodexSpec {
    /// The app-server the thread opens on.
    pub server: CodexServer,
    /// `baseInstructions`: the Cairn, workspace, and project layers.
    pub base_instructions: String,
    /// `developerInstructions`: the agent's role and orientation, when any.
    pub developer_instructions: Option<String>,
    pub service_tier: Option<String>,
    pub native_goal: NativeGoal,
    /// A Codex-native tool the thread is given back. Only a tool-free thread
    /// (`SessionSpec::mcp` is `None`) takes one.
    pub native_tools: CodexNativeTools,
    /// How far a thread carrying Cairn's server may reach beyond it, on
    /// every start, resume, and fork of the thread.
    pub tool_scope: CodexToolScope,
    /// The first turn's text when a resumed thread is gone and a fresh one is
    /// rebuilt from Cairn's transcript. Asked only on that fallback; `None`
    /// keeps the original message.
    pub resume_fallback: Option<Box<dyn FnMut() -> Option<String> + Send>>,
}

impl fmt::Debug for CodexSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexSpec")
            .field("server", &self.server)
            .field("service_tier", &self.service_tier)
            .field("native_goal", &self.native_goal)
            .field("native_tools", &self.native_tools)
            .field("tool_scope", &self.tool_scope)
            .finish_non_exhaustive()
    }
}

/// Which app-server a Codex thread opens on. Both came from
/// [`CodexSessionProvider::start_server`]; they differ in who owns the process.
pub enum CodexServer {
    /// This session's own app-server, read by an owned router
    /// ([`ThreadRouter::start_owned`]) from before the thread opens, so a
    /// server request without a `threadId` (the token refresh) is answered by
    /// the router's handler as it arrives, even while `thread/start` is still
    /// pending. `events` is the router's owner channel: every other message,
    /// in order, which the session reads as its notifications. Stopping the
    /// session stops the server.
    Dedicated {
        router: Arc<ThreadRouter>,
        events: crossbeam_channel::Receiver<Value>,
    },
    /// An app-server many threads share. The session holds no process, its
    /// notifications arrive through the server's router (the caller registers
    /// the opened thread on it before the first turn and puts the receiver in
    /// [`SessionEvents::CodexAppServer`]), and the shared thread is not given
    /// the per-thread MCP attachment check.
    ///
    /// A shared thread sees the MCP servers its server process was started
    /// with ([`ServerLaunch::mcp`]), not the ones in its [`SessionSpec`], so a
    /// host that pools servers keys its pool by server set. Cairn's pool is
    /// always the `cairn` server alone.
    Shared(Arc<ThreadRouter>),
}

impl fmt::Debug for CodexServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Dedicated { .. } => "Dedicated",
            Self::Shared(_) => "Shared",
        })
    }
}

/// The Codex-native tools a thread is given. Cairn's Codex home turns them all
/// off; a tool-free thread may take one back for itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CodexNativeTools {
    #[default]
    None,
    /// Codex's built-in image generation (`image_gen.imagegen`), for an image
    /// worker: see `cairn_models::image::codex`.
    ImageGeneration,
}

/// How far a Codex thread that carries Cairn's server reaches beyond it.
///
/// Cairn's Codex home already removes the native shell, `apply_patch`,
/// subagents, apps, plugins, and image generation from every thread. What it
/// leaves on is Codex's own reach that does not run a command: `view_image`,
/// which reads image files from the machine, and hosted web search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CodexToolScope {
    /// Everything Cairn's Codex home leaves on.
    #[default]
    Ordinary,
    /// Cairn's server is the thread's only reach into a machine, a file, or
    /// the network: the thread is opened with
    /// [`crate::session::codex::params::cairn_only_thread_config`] on top of
    /// the home. For a session whose scope Cairn's resource gate alone
    /// enforces.
    CairnOnly,
}

/// What the thread's native goal should be once it is open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeGoal {
    /// Nothing to reconcile.
    Leave,
    /// No native goal at all (a standing thread driven only by admitted turns).
    Clear,
    /// The job's assigned work.
    Objective(String),
}

/// How one Codex app-server process is started.
pub struct ServerLaunch<'a> {
    /// The Codex CLI, as the host resolved it.
    pub cli_path: &'a str,
    pub cwd: &'a str,
    pub env: &'a BTreeMap<String, String>,
    pub secrets: &'a SecretEnv,
    /// The MCP servers the process is started with, one `-c` override each.
    /// Every thread on it sees this set; a tool-free thread switches each off.
    pub mcp: &'a McpServers,
    /// The `account/login/start` params, when the caller authenticates the
    /// server.
    pub login: Option<&'a Secret<Value>>,
}

/// The Codex provider: an app-server is started first, then threads open on
/// it. Every Codex app-server Cairn runs a session on is started here.
pub trait CodexSessionProvider: SessionProvider {
    fn start_server(
        &self,
        host: &dyn SessionHost,
        launch: ServerLaunch<'_>,
    ) -> Result<Arc<AppServerClient>, SessionError>;
}

#[derive(Debug)]
pub struct ClaudeSpec {
    /// The whole assembled system prompt, delivered as `--system-prompt-file`.
    pub system_prompt: PlacedFile,
    /// Hook settings delivered as `--settings`. A failure to place them
    /// leaves the flag off rather than failing the launch.
    pub hook_settings: Option<PlacedFile>,
    pub mode: ClaudeMode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeMode {
    /// Stream-json on stdin: the first turn is [`SessionControl::open_turn`].
    Interactive,
    /// Print mode: the CLI takes the one prompt as its last argument.
    OneShot { prompt: String },
}

/// A CLI a host can run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cli {
    Claude,
    Codex,
}

/// Why a session did not open. Each variant's text is the underlying
/// message, unchanged; the variant says which step failed, so a caller can
/// report each the way it always has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionError {
    /// The CLI is not installed on the host.
    CliNotFound(String),
    /// Cairn could not install the CLI it manages (see
    /// `cairn_models::managed::ToolInstallError`); the text says what failed
    /// and how to install by hand.
    CliInstallFailed(String),
    /// Preparing the launch failed (placing a file, an invalid spec).
    Setup(String),
    /// The process did not start.
    Spawn(String),
    /// The process started but the conversation could not be opened.
    Protocol(String),
    /// The process started, but a request of the opening handshake got no
    /// answer within its bound, before the turn's input was sent. This is the
    /// shape a lost network route leaves; whether one did is the caller's to
    /// establish from evidence of its own. `process_reaped` says whether the
    /// provider killed and reaped the process it started for this open; when
    /// false, the process is the caller's to stop.
    HandshakeTimeout { text: String, process_reaped: bool },
    /// The conversation opened, but the session's `cairn` MCP server did not
    /// attach to it.
    McpUnavailable(String),
    /// The provider refused to open the session due to an account condition
    /// (signed out or quota exhausted) that Cairn holds rather than retrying.
    ProviderRefused {
        refusal: crate::wire::agy_acp::ProviderRefusal,
        evidence: String,
    },
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CliNotFound(text)
            | Self::CliInstallFailed(text)
            | Self::Setup(text)
            | Self::Spawn(text)
            | Self::Protocol(text)
            | Self::McpUnavailable(text)
            | Self::HandshakeTimeout { text, .. } => f.write_str(text),
            Self::ProviderRefused { evidence, .. } => f.write_str(evidence),
        }
    }
}

impl std::error::Error for SessionError {}

impl From<SessionError> for String {
    fn from(error: SessionError) -> Self {
        error.to_string()
    }
}

/// Where a session's process runs.
pub trait SessionHost: Send + Sync {
    /// The machine, as [`crate::interface::SessionView::host`] names it.
    fn name(&self) -> &str;
    /// The path of `cli` on this host, checked usable.
    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError>;
    /// [`Self::resolve_cli`], telling `on_wait` once, before blocking, when
    /// the CLI is still being installed and the call waits on the install,
    /// and giving up the wait (with [`SessionError::Setup`]) once
    /// `still_wanted` answers false. A host whose CLIs are always in place
    /// never calls either.
    fn resolve_cli_waiting(
        &self,
        cli: Cli,
        on_wait: &mut dyn FnMut(crate::managed::InstallProgress),
        still_wanted: &dyn Fn() -> bool,
    ) -> Result<String, SessionError> {
        let _ = (on_wait, still_wanted);
        self.resolve_cli(cli)
    }
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String>;
    /// Write `contents` to `dir/name` on this host, creating `dir`, and
    /// answer the path the process should be told.
    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String>;
    /// Prepare the Codex home every app-server on this host runs with (its
    /// hardened config and model catalog) and answer its path, for
    /// `CODEX_HOME`.
    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError>;
    /// The path of the Antigravity CLI on this host: the managed, pinned
    /// release ([`crate::managed::agy::AGY`]), installed on first use. Never
    /// an `agy` found on the `PATH`. agy is signed in only on the operator's
    /// own machine, so a host that is not that machine keeps this refusal.
    fn resolve_agy(&self) -> Result<String, SessionError> {
        Err(SessionError::CliNotFound(format!(
            "Antigravity runs only on the operator's own machine, where they installed and signed in to agy; {} is not that host",
            self.name()
        )))
    }
    /// Prepare, on this host, the private agy home and the residence an
    /// Antigravity process starts in
    /// (`crate::session::agy::launch::prepare_dirs`). Refused wherever
    /// [`Self::resolve_agy`] is.
    fn prepare_agy(&self, home: &str, residence: &str) -> Result<(), SessionError> {
        let _ = (home, residence);
        Err(SessionError::CliNotFound(format!(
            "Antigravity runs only on the operator's own machine, where they installed and signed in to agy; {} is not that host",
            self.name()
        )))
    }
}

/// Whether preparing the Codex home refreshes its model catalog first.
#[derive(Debug, Clone, Copy)]
pub enum CodexModels<'a> {
    /// Use the catalog the home already has.
    Keep,
    /// Ask the installed CLI for its current catalog first, signed in with
    /// `login` when given.
    Refresh { login: Option<&'a Secret<Value>> },
}

/// How a CLI conversation is opened.
pub trait SessionProvider: Send + Sync {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError>;
}

/// The OS process behind a session. Empty for a session with no process of
/// its own (a thread on a shared app-server, an in-process HTTP loop), which
/// is what keeps a stop from signalling anything shared.
pub type ProcessHandle = Arc<Mutex<Option<Box<dyn ChildProcess>>>>;

/// What the session emits, for the caller's reader.
pub enum SessionEvents {
    /// Claude's stream-json on stdout, and its stderr.
    ClaudeStream {
        stdout: Box<dyn BufRead + Send>,
        stderr: Option<Box<dyn BufRead + Send>>,
    },
    /// A Codex thread's app-server notifications. `notifications` is `None`
    /// on a shared server, whose pool routes each thread's own.
    CodexAppServer {
        client: Arc<AppServerClient>,
        notifications: Option<crossbeam_channel::Receiver<Value>>,
        /// The provider turn in flight, shared with the thread's control.
        current_turn: Arc<Mutex<Option<String>>>,
    },
    /// Antigravity's ACP event stream produced by the session's JSON-RPC
    /// reader thread, plus its rolling stderr tail for diagnostics.
    AgyAcp {
        events: crossbeam_channel::Receiver<crate::session::events::SessionEvent>,
        stderr_tail: Arc<Mutex<Vec<String>>>,
    },
}

impl fmt::Debug for SessionEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClaudeStream { .. } => f.write_str("ClaudeStream"),
            Self::CodexAppServer { .. } => f.write_str("CodexAppServer"),
            Self::AgyAcp { .. } => f.write_str("AgyAcp"),
        }
    }
}

/// What is known about a live session, carried on it rather than inferred.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionFacts {
    /// The provider key (`claude`, `codex`, `openrouter`, `custom:…`).
    pub provider: String,
    /// The provider's own handle for the conversation, once known.
    pub backend_session_id: Option<String>,
    pub account_id: Option<String>,
    /// The machine the session runs on.
    pub host: String,
    pub model: Option<String>,
}

/// An opened session.
pub struct LaunchedSession {
    pub control: Box<dyn SessionControl>,
    pub events: SessionEvents,
    pub process: ProcessHandle,
    pub facts: SessionFacts,
}

/// Who a message to a live session speaks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputAuthor {
    /// The operator's own words.
    Operator,
    /// Everything else: text Cairn composes, and peer messages and notices it
    /// relays. A provider that can tell the model so marks it as not the
    /// user's.
    Cairn,
}

/// One user message to a live session.
#[derive(Debug, Clone, Copy)]
pub struct SessionInput<'a> {
    pub content: &'a MessageContent,
    /// Cairn's session id.
    pub session_id: &'a str,
    pub parent_tool_use_id: Option<&'a str>,
    pub author: InputAuthor,
}

/// A live session's one writer, shared by everything that talks to it. Empty
/// once the session can no longer be written to.
pub type SharedControl = Arc<Mutex<Option<Box<dyn SessionControl>>>>;

/// What a [`SharedControl`] that has been emptied answers.
pub const NO_SESSION_CONTROL: &str = "Session control not available";

/// A host's answer to a [`crate::session::events::SessionEvent::ServerRequest`]:
/// the JSON-RPC `result`, or an `error` with its code and message.
///
/// Deliberately not `Debug`: a token request's answer carries an access token.
#[derive(Clone, PartialEq)]
pub enum ServerReply {
    Result(Value),
    Error { code: i32, message: String },
}

/// Why Cairn is stopping a session's current turn. Every interrupt names one,
/// so the abort a provider reports afterwards can say who asked for it. A
/// provider abort with no recorded cause was the provider's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterruptCause {
    /// An operator Stop, or an internal stop that ends the turn the same way
    /// (an interrupting message, a model switch, closing an issue). The stop
    /// settles the Cairn turn `user_stop` before it interrupts.
    OperatorStop,
    /// A durable wait parks the run; the wait already yielded the turn.
    DurablePark,
    /// A provider-started goal turn arrived behind a Cairn turn that still
    /// owns the job, and is stopped. It was never Cairn's turn.
    GoalDeferral,
    /// The agent called its terminal tool, so the turn ends at that tool's
    /// boundary as a handoff.
    ArtifactHandoff,
    /// The provider-silence watchdog found the turn silent after its tool
    /// results and interrupted it, leaving the provider's goal to continue.
    WatchdogPostTool,
    /// The process serving the turn is being torn down with this exit reason.
    /// The teardown's finalization settles the turn.
    Teardown { exit_reason: String },
    /// A pooled thread is released from its shared server.
    ThreadRelease,
    /// A one-shot call is over: its answer arrived, its deadline passed, or
    /// it tried a tool it may not use.
    OneShotStop,
}

impl InterruptCause {
    /// The cause's stable name, as recorded on the turn's result event.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OperatorStop => "operator_stop",
            Self::DurablePark => "durable_park",
            Self::GoalDeferral => "goal_deferral",
            Self::ArtifactHandoff => "artifact_handoff",
            Self::WatchdogPostTool => "watchdog_post_tool",
            Self::Teardown { .. } => "teardown",
            Self::ThreadRelease => "thread_release",
            Self::OneShotStop => "one_shot_stop",
        }
    }
}

/// What an interrupt leaves of the session's process, said by the provider
/// when it is asked. The request is not its acknowledgement: the turn's own
/// terminal event (or the process's exit) is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InterruptDisposition {
    /// The turn stops and the process stays, ready for the next message
    /// (Claude's control request, Codex's `turn/interrupt`, an HTTP loop).
    SessionStays,
    /// The turn stops and the process exits after reporting it. Continuing the
    /// conversation takes a new process resumed by its id (Antigravity, whose
    /// only interrupt is SIGINT).
    ProcessExits,
}

/// How long an exact-turn interrupt waits for the provider to report that the
/// turn it named ended.
pub const EXACT_INTERRUPT_ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The turn an exact-turn interrupt names.
#[derive(Debug, Clone, Copy)]
pub struct ExactTurn<'a> {
    /// The turn as the provider's watchdog lease names it.
    pub provider_turn_id: &'a str,
    /// The turn the host is serving on this session now, if any. A provider
    /// whose stream carries no turn identity (Claude) names its turns by the
    /// host's, so it checks the lease against this.
    pub host_turn_id: Option<&'a str>,
}

/// What an exact-turn interrupt found: the turn it named had already ended, or
/// it was interrupted and the provider reported its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactTurnInterrupt {
    AlreadyTerminal {
        terminal_observed_at_ms: i64,
    },
    Acknowledged {
        interrupt_response_at_ms: i64,
        terminal_observed_at_ms: i64,
    },
}

/// Why an exact-turn interrupt did not end the turn it named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactTurnInterruptError {
    /// This session cannot interrupt one named turn and confirm that it ended.
    Unsupported,
    /// The session is serving a different turn; nothing was interrupted.
    TargetAdvanced(String),
    /// The interrupt was not delivered, or the provider refused it.
    Delivery(String),
    /// The interrupt was delivered, but the turn's end was not observed within
    /// [`EXACT_INTERRUPT_ACK_TIMEOUT`]. The provider may still be in the turn.
    Unacknowledged(String),
}

impl fmt::Display for ExactTurnInterruptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => f.write_str("this session cannot interrupt an exact turn"),
            Self::TargetAdvanced(detail)
            | Self::Delivery(detail)
            | Self::Unacknowledged(detail) => f.write_str(detail),
        }
    }
}

/// The only writer to a live session.
pub trait SessionControl: Send + Any {
    /// The provider sends its streamed tool-use ID on Cairn MCP callbacks.
    fn correlates_mcp_callbacks(&self) -> bool {
        false
    }

    /// The conversation's first turn. It is its own operation because each
    /// CLI's opening message differs from a later one (Claude's carries no
    /// session reference; Codex's first `turn/start` carries the output
    /// schema). `author` is decided by the same rule as a later message's.
    fn open_turn(&mut self, content: &MessageContent, author: InputAuthor) -> Result<(), String>;
    /// A later message.
    fn send(&mut self, input: &SessionInput<'_>) -> Result<(), String>;
    /// Stop the current turn, because of `cause`, and say what that leaves
    /// of the process.
    fn interrupt(&mut self, cause: InterruptCause) -> Result<InterruptDisposition, String>;
    /// Interrupt exactly `turn`, because of `cause`, and wait (bounded by
    /// [`EXACT_INTERRUPT_ACK_TIMEOUT`]) until the provider reports that turn
    /// ended. The process stays. A control that cannot confirm the end of one
    /// named turn says so, and its caller takes another way.
    fn interrupt_exact_turn(
        &mut self,
        _turn: ExactTurn<'_>,
        _cause: InterruptCause,
    ) -> Result<ExactTurnInterrupt, ExactTurnInterruptError> {
        Err(ExactTurnInterruptError::Unsupported)
    }
    /// The cause of the interrupt that the session's latest turn end answered,
    /// taken once. `None` when no interrupt Cairn sent was answered by it, and
    /// from a provider whose own reader attributes its aborts (Codex).
    fn take_answered_interrupt_cause(&mut self) -> Option<InterruptCause> {
        None
    }
    fn set_model(&mut self, model: &str) -> Result<(), String>;
    fn set_permission_mode(&mut self, mode: &str) -> Result<(), String>;
    /// Hand the live process a renewed credential (`generation` of it), so it
    /// authenticates with that from its next request on without restarting.
    /// A provider or mode that cannot take one says so.
    fn update_credential(&mut self, _env: &SecretEnv, _generation: u64) -> Result<(), String> {
        Err("this session cannot take a credential update".to_string())
    }
    /// Answer the server request the session raised as `id`. A provider whose
    /// sessions raise none says so.
    fn reply(&mut self, _id: &Value, _reply: ServerReply) -> Result<(), String> {
        Err("this session takes no replies".to_string())
    }
    /// Apply an exact verified rewind without sending a prompt. Only providers
    /// whose cut is durable before the next input implement this operation.
    /// The caller must mark continuation unsafe before calling it.
    fn prepare_rewind(&mut self, _rewind: &NativeRewind) -> Result<String, String> {
        Err("this session cannot prepare a durable rewind on its live control".into())
    }
    /// What the provider reported about the message [`Self::open_turn`] or
    /// [`Self::send`] last delivered, read right after that delivery to
    /// record its rewind checkpoint. `None` from a provider whose delivery
    /// reports nothing a rewind could use.
    fn delivery_receipt(&self) -> Option<DeliveryReceipt> {
        None
    }
    /// Provider-specific operations (Codex goals) downcast through here.
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secrets_debug_names_but_never_shows_values() {
        let env = SecretEnv::new()
            .with("ANTHROPIC_API_KEY", "sk-ant-very-secret")
            .with("FIXTURE_MCP_TOKEN", "bearer-value");
        let debug = format!("{env:?}");
        assert!(debug.contains("ANTHROPIC_API_KEY"));
        assert!(!debug.contains("sk-ant-very-secret"));
        assert!(!debug.contains("bearer-value"));

        let secret = Secret::new(serde_json::json!({"accessToken": "tok-123"}));
        assert!(!format!("{secret:?}").contains("tok-123"));
        assert_eq!(secret.expose()["accessToken"], "tok-123");
    }

    #[test]
    fn secrets_reach_only_the_spawn_environment() {
        let config = SecretEnv::new()
            .with("FIXTURE_MCP_TOKEN", "bearer-value")
            .apply(SpawnConfig::new("claude"));
        assert!(config
            .env
            .iter()
            .any(|(name, value)| name == "FIXTURE_MCP_TOKEN" && value == "bearer-value"));
    }

    /// Neither secret type may be serializable: the compile-time half of the
    /// rule that a secret never reaches a stored row.
    #[test]
    fn secret_types_are_not_serializable() {
        use std::marker::PhantomData;
        struct Probe<T>(PhantomData<T>);
        trait Fallback {
            fn serializable(&self) -> bool {
                false
            }
        }
        impl<T> Fallback for Probe<T> {}
        impl<T: serde::Serialize> Probe<T> {
            fn serializable(&self) -> bool {
                true
            }
        }
        // The probe itself answers: a serializable type takes the inherent method.
        assert!(Probe::<String>(PhantomData).serializable());
        assert!(!Probe::<SecretEnv>(PhantomData).serializable());
        assert!(!Probe::<Secret<Value>>(PhantomData).serializable());
    }
}
