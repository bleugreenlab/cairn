use std::collections::BTreeMap;
use std::fmt;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::thread_router::{Scoped, ThreadRouter};
use cairn_models::interface::session::{
    ApprovalMode, Cli, CodexModels, CodexNativeTools, CodexServer, CodexSessionProvider, CodexSpec,
    CodexToolScope, LaunchedSession, NativeGoal, ProviderSpec, Secret, SecretEnv, ServerLaunch,
    SessionError, SessionEvents, SessionHost, SessionProvider, SessionSpec, SessionStart,
};
use cairn_models::managed::agy::AGY;
use cairn_models::managed::claude::CLAUDE;
use cairn_models::managed::codex::CODEX;
use cairn_models::managed::{ManagedTool, ManagedTools, RefusingSource};
use cairn_models::session::codex::{CodexAppServer, CodexControl};
use cairn_models::session::local::LocalSessionHost;
use cairn_models::session::mcp::{McpServer, McpServers, McpTransport};
use cairn_models::wire::codex_app_server::{
    Notification, AUTH_TOKENS_REFRESH_METHOD, SUPPORTED_SERVER_REQUESTS,
};
use cairn_models::wire::MessageContent;
use cairn_platform::services::process::{
    ChildProcess, CommandOutput, ProcessSpawner, RealProcessSpawner, SpawnConfig,
};
use crossbeam_channel::Receiver;
use serde_json::{json, Value};

use crate::fake_responses::FakeResponses;

pub const ROOT_ENV: &str = "CAIRN_CODEX_CONTRACT_ROOT";

pub fn record_probe(probe: &str, observed: Value) {
    let line = json!({
        "probe": probe,
        "platform": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "observed": observed,
    });
    eprintln!("CODEX_POOL_PROBE {line}");
    if let Some(path) = std::env::var_os("CAIRN_CODEX_PROBE_RECORD") {
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let _ = file.write_all(format!("{line}\n").as_bytes());
        }
    }
}

pub const FAKE_MODEL: &str = "fake-model";

pub const MCP_ELICITATION: &str = "mcpServer/elicitation/request";

const PROVIDER_KEY_ENV: &str = "CONTRACT_PROVIDER_KEY";

// WHY: the pinned Codex's ModelInfo requires every field in this entry.
const MODELS_CACHE: &str = r#"{"fetched_at":"2026-10-18T00:00:00Z","client_version":"0.0.0","models":[{"slug":"fake-model","display_name":"Contract fake","description":"The codex-contract suite's fake provider model","default_reasoning_level":"low","supported_reasoning_levels":[{"effort":"low","description":"low"}],"shell_type":"shell_command","visibility":"list","supported_in_api":true,"base_instructions":"You are the codex-contract fake model.","priority":1,"availability_nux":null,"upgrade":null,"support_verbosity":false,"default_verbosity":null,"apply_patch_tool_type":"freeform","truncation_policy":{"mode":"tokens","limit":10000},"context_window":258400,"experimental_supported_tools":[]}]}"#;

#[derive(Debug)]
pub struct CaseFailure {
    pub case: &'static str,
    pub detail: String,
    pub setup: bool,
}

impl fmt::Display for CaseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "codex-contract case `{}` failed: {}",
            self.case, self.detail
        )
    }
}

pub type CaseResult = Result<(), CaseFailure>;

#[derive(Clone, Copy)]
pub struct Check(pub &'static str);

impl Check {
    pub fn fail(self, detail: impl Into<String>) -> CaseFailure {
        CaseFailure {
            case: self.0,
            detail: detail.into(),
            setup: false,
        }
    }

    pub fn setup<T, E: fmt::Display>(
        self,
        result: Result<T, E>,
        what: &str,
    ) -> Result<T, CaseFailure> {
        result.map_err(|error| CaseFailure {
            setup: true,
            ..self.fail(format!("{what}: {error}"))
        })
    }

    pub fn that(self, holds: bool, detail: impl FnOnce() -> String) -> CaseResult {
        if holds {
            Ok(())
        } else {
            Err(self.fail(detail()))
        }
    }

    pub fn ok<T, E: fmt::Display>(
        self,
        result: Result<T, E>,
        what: &str,
    ) -> Result<T, CaseFailure> {
        result.map_err(|error| self.fail(format!("{what}: {error}")))
    }

    pub fn some<T>(self, value: Option<T>, what: &str) -> Result<T, CaseFailure> {
        value.ok_or_else(|| self.fail(format!("never observed {what}")))
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Surface {
    InterruptMismatchText,
    NoActiveTurnText,
    MissingRolloutText,
    GoalStatusRenamed,
    WillRetryDropped,
    CapacitySentence,
    TurnStatusRenamed,
    McpItemRenamed,
    UnhandledServerRequest,
    ThreadStartParamRejected,
    Egress,
    ConfigWarning,
    ThreadStartAwaitsServerRequest,
    RefreshNeverSent,
    ProjectTrustRemoved,
    ThreadProjectTrustRemoved,
    ApprovalsReviewerDropped,
    FeatureGatesUnset,
    GitDirUnset,
}

impl Surface {
    fn arg(self) -> &'static str {
        match self {
            Self::InterruptMismatchText => "interrupt-mismatch-text",
            Self::NoActiveTurnText => "no-active-turn-text",
            Self::MissingRolloutText => "missing-rollout-text",
            Self::GoalStatusRenamed => "goal-status-renamed",
            Self::WillRetryDropped => "will-retry-dropped",
            Self::CapacitySentence => "capacity-sentence",
            Self::TurnStatusRenamed => "turn-status-renamed",
            Self::McpItemRenamed => "mcp-item-renamed",
            Self::UnhandledServerRequest => "unhandled-server-request",
            Self::ThreadStartParamRejected => "thread-start-param-rejected",
            Self::Egress => "egress",
            Self::ConfigWarning => "config-warning",
            Self::ThreadStartAwaitsServerRequest => "thread-start-awaits-server-request",
            Self::RefreshNeverSent => "refresh-never-sent",
            Self::ProjectTrustRemoved => "project-trust-removed",
            Self::ThreadProjectTrustRemoved => "thread-project-trust-removed",
            Self::ApprovalsReviewerDropped => "approvals-reviewer-dropped",
            Self::FeatureGatesUnset => "feature-gates-unset",
            Self::GitDirUnset => "git-dir-unset",
        }
    }
}

pub fn bun() -> String {
    std::env::var_os("PATH")
        .and_then(|path| {
            std::env::split_paths(&path)
                .map(|dir| dir.join("bun"))
                .find(|candidate| candidate.is_file())
        })
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| "bun".to_string())
}

fn suite_file(name: &str) -> String {
    // WHY: the pool contract includes this module from a sibling crate.
    format!(
        "{}/../cairn-models/tests/codex_contract/{name}",
        env!("CARGO_MANIFEST_DIR")
    )
}

pub fn fixture_mcp() -> McpServers {
    McpServers::new(vec![McpServer {
        name: "fixture".to_string(),
        transport: McpTransport::Stdio {
            command: bun(),
            args: vec![suite_file("mcp_fixture.ts")],
            env: BTreeMap::new(),
            inherit_env: Vec::new(),
        },
        required_tools: vec!["echo".to_string(), "hang".to_string()],
    }])
    .expect("the fixture server name is valid")
}

pub fn logged_fixture_mcp(log: &Path) -> McpServers {
    McpServers::new(vec![McpServer {
        name: "fixture".to_string(),
        transport: McpTransport::Stdio {
            command: bun(),
            args: vec![
                suite_file("mcp_fixture.ts"),
                log.to_string_lossy().into_owned(),
            ],
            env: BTreeMap::new(),
            inherit_env: Vec::new(),
        },
        required_tools: vec!["echo".to_string(), "hang".to_string()],
    }])
    .expect("the fixture server name is valid")
}

pub struct FixtureLog {
    path: PathBuf,
}

impl FixtureLog {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn events(&self) -> Vec<Value> {
        std::fs::read_to_string(&self.path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    pub fn named(&self, event: &str) -> Vec<Value> {
        self.events()
            .into_iter()
            .filter(|logged| logged["event"] == event)
            .collect()
    }

    pub fn live_pids(&self) -> std::collections::BTreeSet<u64> {
        let pid = |logged: &Value| logged["pid"].as_u64();
        let exited: std::collections::BTreeSet<u64> =
            self.named("exit").iter().filter_map(pid).collect();
        self.named("start")
            .iter()
            .filter_map(pid)
            .filter(|started| !exited.contains(started))
            .collect()
    }

    pub fn until(&self, timeout: Duration, holds: impl Fn(&Value) -> bool) -> Option<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(found) = self.events().into_iter().find(|logged| holds(logged)) {
                return Some(found);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

pub fn expired_chatgpt_login() -> Secret<Value> {
    let encode =
        |value: Value| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string());
    let token = format!(
        "{}.{}.{}",
        encode(json!({"alg": "none", "typ": "JWT"})),
        encode(json!({
            "exp": 1_700_000_000u64, "iat": 1_690_000_000u64,
            "email": "contract@example.invalid",
            "https://api.openai.com/auth": {
                "chatgpt_account_id": "contract-account",
                "chatgpt_plan_type": "pro",
                "chatgpt_user_id": "contract-user"
            }
        })),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("unsigned"),
    );
    Secret::new(json!({
        "type": "chatgptAuthTokens",
        "idToken": token,
        "accessToken": token,
        "chatgptAccountId": "contract-account",
    }))
}

pub fn api_key_login() -> Secret<Value> {
    Secret::new(json!({"type": "apiKey", "apiKey": "contract"}))
}

#[derive(Clone, Default)]
struct Tap {
    sent: Arc<Mutex<Vec<String>>>,
    received: Arc<Mutex<Vec<String>>>,
    stderr: Arc<Mutex<Vec<String>>>,
}

struct TapSpawner(Tap);

impl ProcessSpawner for TapSpawner {
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        let child = RealProcessSpawner.spawn(config)?;
        Ok(Box::new(TapChild {
            inner: child,
            tap: self.0.clone(),
        }))
    }

    fn run(&self, config: SpawnConfig) -> Result<CommandOutput, String> {
        RealProcessSpawner.run(config)
    }
}

struct TapChild {
    inner: Box<dyn ChildProcess>,
    tap: Tap,
}

impl ChildProcess for TapChild {
    fn id(&self) -> u32 {
        self.inner.id()
    }

    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        let inner = self.inner.take_stdout()?;
        Some(Box::new(BufReader::new(TapReader {
            inner,
            lines: TapLines::new(&self.tap.received),
        })))
    }

    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        if let Some(stderr) = self.inner.take_stderr() {
            let lines = self.tap.stderr.clone();
            std::thread::spawn(move || {
                for line in stderr.lines().map_while(Result::ok) {
                    let mut lines = lines.lock().unwrap();
                    if lines.len() == 200 {
                        lines.remove(0);
                    }
                    lines.push(line);
                }
            });
        }
        None
    }

    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        let inner = self.inner.take_stdin()?;
        Some(Box::new(TapWriter {
            inner,
            lines: TapLines::new(&self.tap.sent),
        }))
    }

    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.inner.try_wait()
    }

    fn kill(&mut self) -> std::io::Result<()> {
        self.inner.kill()
    }
}

struct TapLines {
    pending: Vec<u8>,
    into: Arc<Mutex<Vec<String>>>,
}

impl TapLines {
    fn new(into: &Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            pending: Vec::new(),
            into: into.clone(),
        }
    }

    fn extend(&mut self, data: &[u8]) {
        self.pending.extend_from_slice(data);
        while let Some(end) = self.pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=end).collect();
            self.into
                .lock()
                .unwrap()
                .push(String::from_utf8_lossy(&line).trim().to_string());
        }
    }
}

struct TapReader {
    inner: Box<dyn BufRead + Send>,
    lines: TapLines,
}

impl Read for TapReader {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(into)?;
        self.lines.extend(&into[..read]);
        Ok(read)
    }
}

struct TapWriter {
    inner: Box<dyn Write + Send>,
    lines: TapLines,
}

impl Write for TapWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(data)?;
        self.lines.extend(&data[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

pub struct ContractHost {
    inner: LocalSessionHost,
    provider: Option<(String, String)>,
    broken: Option<(Surface, PathBuf)>,
    rendered: Arc<Mutex<Option<String>>>,
}

impl SessionHost for ContractHost {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        let real = self.inner.resolve_cli(cli)?;
        let (Cli::Codex, Some((surface, dir))) = (cli, &self.broken) else {
            return Ok(real);
        };
        let wrapper = dir.join("codex-broken");
        let script = format!(
            "#!/bin/sh\nexec '{}' '{}' '{}' '{}' \"$@\"\n",
            bun(),
            suite_file("break_proxy.ts"),
            surface.arg(),
            real
        );
        std::fs::write(&wrapper, script).map_err(|error| SessionError::Setup(error.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))
                .map_err(|error| SessionError::Setup(error.to_string()))?;
        }
        Ok(wrapper.to_string_lossy().into_owned())
    }

    fn spawn(&self, mut config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        if matches!(self.broken, Some((Surface::GitDirUnset, _))) {
            config.env.remove("GIT_DIR");
        }
        self.inner.spawn(config)
    }

    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        self.inner.place_file(dir, name, contents)
    }

    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        let home = self.inner.prepare_codex_home(models)?;
        let path = Path::new(&home).join("config.toml");
        let rendered = std::fs::read_to_string(&path)
            .map_err(|error| SessionError::Setup(error.to_string()))?;
        *self.rendered.lock().unwrap() = Some(rendered.clone());
        let (top, tables) = self.provider.clone().unwrap_or_default();
        let rendered = match self.broken {
            Some((Surface::FeatureGatesUnset, _)) => {
                rendered.replace("\nstatsig_gates = false\n", "\n")
            }
            _ => rendered,
        };
        std::fs::write(&path, format!("{top}{rendered}{tables}"))
            .map_err(|error| SessionError::Setup(error.to_string()))?;
        Ok(home)
    }
}

pub struct Open {
    pub start: SessionStart,
    pub mcp: Option<McpServers>,
    pub goal: NativeGoal,
    pub effort: Option<String>,
    pub model: Option<String>,
    pub cwd: Option<PathBuf>,
    pub shared: bool,
    pub scope: CodexToolScope,
    pub approval: ApprovalMode,
}

impl Open {
    pub fn new() -> Self {
        Self {
            start: SessionStart::New {
                session_id: uuid::Uuid::new_v4().to_string(),
            },
            mcp: None,
            goal: NativeGoal::Leave,
            effort: None,
            model: Some(FAKE_MODEL.to_string()),
            cwd: None,
            shared: false,
            scope: CodexToolScope::Ordinary,
            approval: ApprovalMode::Allow,
        }
    }

    pub fn ask(mut self) -> Self {
        self.approval = ApprovalMode::Ask;
        self
    }

    pub fn fork(mut self, source_backend_id: &str) -> Self {
        self.start = SessionStart::Fork {
            source_backend_id: source_backend_id.to_string(),
            session_id: uuid::Uuid::new_v4().to_string(),
        };
        self
    }

    pub fn snapshot(mut self, source_backend_id: &str, through: Option<&str>) -> Self {
        self.start = SessionStart::Snapshot {
            source_backend_id: source_backend_id.to_string(),
            session_id: uuid::Uuid::new_v4().to_string(),
            through: through.map(str::to_string),
        };
        self
    }

    pub fn scope(mut self, scope: CodexToolScope) -> Self {
        self.scope = scope;
        self
    }

    pub fn mcp(mut self, servers: McpServers) -> Self {
        self.mcp = Some(servers);
        self
    }

    pub fn resume(mut self, backend_id: &str) -> Self {
        self.start = SessionStart::Resume {
            backend_id: backend_id.to_string(),
            session_id: uuid::Uuid::new_v4().to_string(),
        };
        self
    }

    pub fn effort(mut self, effort: &str) -> Self {
        self.effort = Some(effort.to_string());
        self
    }
}

pub struct Session {
    pub launched: LaunchedSession,
    pub thread_id: String,
    pub current_turn: Arc<Mutex<Option<String>>>,
    opened: bool,
}

impl Session {
    pub fn control(&mut self) -> &mut CodexControl {
        self.launched
            .control
            .as_any_mut()
            .downcast_mut::<CodexControl>()
            .expect("a Codex session's control is CodexControl")
    }

    pub fn turn(&mut self, text: &str) -> Result<String, String> {
        let content = MessageContent::text(text);
        if self.opened {
            self.control().send_turn(&content)?;
        } else {
            self.launched.control.open_turn(
                &content,
                cairn_models::interface::session::InputAuthor::Operator,
            )?;
            self.opened = true;
        }
        self.current_turn
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "turn/start answered no turn id".to_string())
    }
}

pub struct Stream {
    rx: Receiver<Value>,
    client: Arc<AppServerClient>,
    pub seen: Vec<Value>,
    pub requests: Vec<String>,
    pub accept_elicitations: bool,
}

impl Stream {
    fn new(client: &Arc<AppServerClient>, rx: Receiver<Value>) -> Self {
        Self {
            rx,
            client: client.clone(),
            seen: Vec::new(),
            requests: Vec::new(),
            accept_elicitations: false,
        }
    }

    pub fn until(
        &mut self,
        timeout: Duration,
        mut stop: impl FnMut(&Value) -> bool,
    ) -> Option<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self.rx.recv_timeout(left).ok()?;
            match Notification::parse(&message) {
                Notification::AuthTokensRefreshRequest { id } => {
                    self.requests.push(AUTH_TOKENS_REFRESH_METHOD.to_string());
                    let _ =
                        self.client
                            .respond_error(id, -32000, "codex-contract has no credential");
                }
                Notification::ServerRequest { id, method } => {
                    self.requests.push(method.to_string());
                    let _ = if self.accept_elicitations && method == MCP_ELICITATION {
                        self.client.respond(
                            id,
                            json!({"action": "accept", "content": null, "_meta": null}),
                        )
                    } else {
                        self.client
                            .respond_error(id, -32601, "codex-contract declines")
                    };
                }
                _ => {}
            }
            self.seen.push(message.clone());
            if stop(&message) {
                return Some(message);
            }
        }
    }

    pub fn drain(&mut self, period: Duration) {
        self.until(period, |_| false);
    }

    pub fn unsupported_requests(&self) -> Vec<String> {
        self.requests
            .iter()
            .filter(|method| !SUPPORTED_SERVER_REQUESTS.contains(&method.as_str()))
            .cloned()
            .collect()
    }
}

pub fn method_of(message: &Value) -> Option<&str> {
    message.get("method").and_then(Value::as_str)
}

pub fn thread_of(message: &Value) -> Option<&str> {
    message.pointer("/params/threadId").and_then(Value::as_str)
}

pub struct ContractEnv {
    pub fake: FakeResponses,
    staged: PathBuf,
    dir: tempfile::TempDir,
    managed: Arc<ManagedTool>,
    codex_home: PathBuf,
    work: PathBuf,
    tap: Tap,
    rendered: Arc<Mutex<Option<String>>>,
    broken: Option<Surface>,
    retries: u32,
    chatgpt_provider: bool,
    websocket_overload: bool,
    openai_ca: Option<PathBuf>,
    servers: Mutex<Vec<Server>>,
}

struct Server {
    client: Arc<AppServerClient>,
    router: Arc<ThreadRouter>,
    events: Receiver<Value>,
}

impl ContractEnv {
    pub fn new() -> Result<Self, String> {
        let root = std::env::var_os(ROOT_ENV).ok_or_else(|| {
            format!("{ROOT_ENV} is unset: run `bun run codex:contract`, which stages the pinned Codex package")
        })?;
        let pin = CODEX.embedded();
        let target =
            (CODEX.host_target)().ok_or("OpenAI publishes no Codex package for this host")?;
        let archive_name = (CODEX.download_file_name)(target, &pin.version);
        let staged = Path::new(&root).join("downloads").join(&archive_name);
        if !staged.is_file() {
            return Err(format!(
                "{} is missing: `bun run codex:pin fetch` stages it",
                staged.display()
            ));
        }
        // WHY: unpacking per test in parallel times out Cairn's version probe, so one install is shared.
        let shared = Path::new(&root).join("managed");
        let managed = Arc::new(install_root(&shared));
        with_install_lock(Path::new(&root), || {
            stage(&shared, &staged)?;
            managed
                .ensure()
                .map(|_| ())
                .map_err(|error| error.to_string())
        })?;
        let dir = tempfile::tempdir().map_err(|error| error.to_string())?;
        let codex_home = dir.path().join("codex-home");
        let work = dir.path().join("work");
        for path in [&codex_home, &work] {
            std::fs::create_dir_all(path).map_err(|error| error.to_string())?;
        }
        std::fs::write(codex_home.join("models_cache.json"), MODELS_CACHE)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            fake: FakeResponses::start().map_err(|error| error.to_string())?,
            staged,
            dir,
            managed,
            codex_home,
            work,
            tap: Tap::default(),
            rendered: Arc::new(Mutex::new(None)),
            broken: None,
            retries: 0,
            chatgpt_provider: false,
            websocket_overload: false,
            openai_ca: None,
            servers: Mutex::new(Vec::new()),
        })
    }

    pub fn broken(mut self, surface: Surface) -> Self {
        self.broken = Some(surface);
        self
    }

    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    // WHY: Codex's startup prewarm meets the rejected login inside thread/start and asks the host for a token refresh.
    pub fn chatgpt_provider(mut self) -> Self {
        self.chatgpt_provider = true;
        self.fake.reject_auth();
        self
    }

    pub fn openai_provider(mut self) -> Self {
        let ca = self
            .fake
            .answer_for_openai()
            .expect("minting the fake OpenAI certificate");
        let path = self.dir.path().join("openai-ca.pem");
        std::fs::write(&path, ca).expect("writing the fake OpenAI certificate");
        self.openai_ca = Some(path);
        self
    }

    pub fn websocket_overload(mut self) -> Self {
        self.websocket_overload = true;
        self.fake.overload_websocket_upgrades();
        self
    }

    pub fn websocket_overload_split_body(self) -> Self {
        let env = self.websocket_overload();
        env.fake.split_websocket_overload_body();
        env
    }

    #[cfg(unix)]
    pub fn codex_home(&self) -> &Path {
        &self.codex_home
    }

    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    pub fn managed(&self) -> &Arc<ManagedTool> {
        &self.managed
    }

    pub fn fresh_managed(&self) -> Result<ManagedTool, String> {
        let root = self.dir.path().join("fresh");
        stage(&root, &self.staged)?;
        Ok(install_root(&root))
    }

    pub fn logged_fixture(&self, name: &str) -> (McpServers, FixtureLog) {
        let path = self.dir.path().join(format!("{name}.jsonl"));
        (logged_fixture_mcp(&path), FixtureLog::new(path))
    }

    pub fn server_pid(&self, client: &Arc<AppServerClient>) -> Option<u32> {
        let child = client.child_handle();
        let guard = child.lock().ok()?;
        guard.as_ref().map(|child| child.id())
    }

    pub fn rendered_config(&self) -> Option<String> {
        self.rendered.lock().unwrap().clone()
    }

    pub fn sent(&self) -> Vec<String> {
        self.tap.sent.lock().unwrap().clone()
    }

    pub fn forget_traffic(&self) {
        self.tap.sent.lock().unwrap().clear();
        self.tap.received.lock().unwrap().clear();
    }

    pub fn reviewers_reported(&self, method: &str) -> Vec<Value> {
        let parsed = |lines: &Mutex<Vec<String>>| -> Vec<Value> {
            lines
                .lock()
                .unwrap()
                .iter()
                .filter_map(|line| serde_json::from_str(line).ok())
                .collect()
        };
        let received = parsed(&self.tap.received);
        parsed(&self.tap.sent)
            .iter()
            .filter(|request| method_of(request) == Some(method))
            .filter_map(|request| {
                received
                    .iter()
                    .find(|answer| answer.get("method").is_none() && answer["id"] == request["id"])
            })
            .map(|answer| answer["result"]["approvalsReviewer"].clone())
            .collect()
    }

    pub fn host(&self) -> ContractHost {
        let base = self.fake.base_url();
        let retries = self.retries;
        ContractHost {
            inner: LocalSessionHost::new(
                Arc::new(TapSpawner(self.tap.clone())),
                &self.codex_home,
                ManagedTools {
                    codex: self.managed.clone(),
                    claude: Arc::new(ManagedTool::new(
                        &CLAUDE,
                        self.dir.path().join("no-claude"),
                        self.dir.path().join("bin"),
                        Arc::new(RefusingSource),
                        Arc::new(RefusingSource),
                    )),
                    agy: Arc::new(ManagedTool::new(
                        &AGY,
                        self.dir.path().join("no-agy"),
                        self.dir.path().join("bin"),
                        Arc::new(RefusingSource),
                        Arc::new(RefusingSource),
                    )),
                },
            ),
            provider: self.openai_ca.is_none().then(|| {
                let auth = if self.chatgpt_provider {
                    "requires_openai_auth = true\nsupports_websockets = true\n".to_string()
                } else {
                    format!("env_key = \"{PROVIDER_KEY_ENV}\"\n")
                };
                let (websocket, stream_retries) = if self.websocket_overload {
                    ("supports_websockets = true\n", 5)
                } else {
                    ("", retries)
                };
                (
                    "model_provider = \"contract\"\n".to_string(),
                    format!(
                        "\n[model_providers.contract]\nname = \"contract\"\nbase_url = \"{base}\"\nwire_api = \"responses\"\n{auth}{websocket}request_max_retries = {retries}\nstream_max_retries = {stream_retries}\nstream_idle_timeout_ms = 60000\n"
                    ),
                )
            }),
            broken: self
                .broken
                .map(|surface| (surface, self.dir.path().to_path_buf())),
            rendered: self.rendered.clone(),
        }
    }

    pub fn launch(
        &self,
        mcp: Option<&McpServers>,
        login: Option<&Secret<Value>>,
    ) -> Result<Arc<AppServerClient>, String> {
        let client = self.launch_unrouted(mcp, login)?;
        let (router, events) = ThreadRouter::start_owned(client.clone(), |_, _| Scoped::Passed);
        self.servers.lock().unwrap().push(Server {
            client: client.clone(),
            router,
            events,
        });
        Ok(client)
    }

    pub fn launch_unrouted(
        &self,
        mcp: Option<&McpServers>,
        login: Option<&Secret<Value>>,
    ) -> Result<Arc<AppServerClient>, String> {
        let host = self.host();
        let cli = host.resolve_cli(Cli::Codex)?;
        let home = host.prepare_codex_home(CodexModels::Keep)?;
        let proxy = self.fake.proxy_url();
        let mut env = BTreeMap::from([
            ("CODEX_HOME".to_string(), home),
            ("CAIRN_RUN_ID".to_string(), "codex-contract".to_string()),
            #[cfg(unix)]
            (
                "PATH".to_string(),
                crate::git_recorder::path_with_recorder(self.dir()),
            ),
            (
                "RUST_LOG".to_string(),
                std::env::var("CAIRN_CODEX_CONTRACT_RUST_LOG")
                    .unwrap_or_else(|_| "warn".to_string()),
            ),
            ("NO_PROXY".to_string(), "127.0.0.1,localhost".to_string()),
            ("no_proxy".to_string(), "127.0.0.1,localhost".to_string()),
        ]);
        for name in [
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        ] {
            env.insert(name.to_string(), proxy.clone());
        }
        if let Some(ca) = &self.openai_ca {
            env.insert(
                "CODEX_CA_CERTIFICATE".to_string(),
                ca.to_string_lossy().into_owned(),
            );
        }
        let secrets = SecretEnv::new().with(PROVIDER_KEY_ENV, "contract");
        let none = McpServers::new(Vec::new()).expect("an empty server set is valid");
        let started = Instant::now();
        CodexAppServer
            .start_server(
                &host,
                ServerLaunch {
                    cli_path: &cli,
                    cwd: &self.work.to_string_lossy(),
                    env: &env,
                    secrets: &secrets,
                    mcp: mcp.unwrap_or(&none),
                    login,
                },
            )
            .map_err(|error| {
                format!(
                    "{error} (after {:?})\ncodex stderr:\n{}",
                    started.elapsed(),
                    self.stderr_tail()
                )
            })
    }

    fn server(&self, client: &Arc<AppServerClient>) -> (Arc<ThreadRouter>, Receiver<Value>) {
        let servers = self.servers.lock().unwrap();
        let server = servers
            .iter()
            .find(|server| Arc::ptr_eq(&server.client, client))
            .expect("every client a case uses comes from ContractEnv::launch");
        (server.router.clone(), server.events.clone())
    }

    pub fn stream(&self, client: &Arc<AppServerClient>) -> Stream {
        Stream::new(client, self.server(client).1)
    }

    pub fn open(&self, client: &Arc<AppServerClient>, open: Open) -> Result<Session, String> {
        let (router, events) = self.server(client);
        let spec = SessionSpec {
            start: open.start,
            model: open.model,
            effort: open.effort,
            approval: open.approval,
            output_schema: None,
            cwd: open
                .cwd
                .unwrap_or_else(|| self.work.clone())
                .to_string_lossy()
                .into_owned(),
            env: BTreeMap::new(),
            mcp: open.mcp,
            secrets: SecretEnv::new(),
            account_id: None,
            provider: ProviderSpec::Codex(CodexSpec {
                server: if open.shared {
                    CodexServer::Shared(router)
                } else {
                    CodexServer::Dedicated { router, events }
                },
                base_instructions: "You are the codex-contract test agent.".to_string(),
                developer_instructions: None,
                service_tier: None,
                native_goal: open.goal,
                native_tools: CodexNativeTools::None,
                tool_scope: open.scope,
                resume_launch: None,
                resume_fallback: Some(Box::new(|| Some("contract transcript".to_string()))),
            }),
        };
        let launched = CodexAppServer.open(&self.host(), spec)?;
        let thread_id = launched
            .facts
            .backend_session_id
            .clone()
            .ok_or("the opened session names no thread")?;
        let SessionEvents::CodexAppServer { current_turn, .. } = &launched.events else {
            return Err("a Codex session emits app-server events".to_string());
        };
        let current_turn = current_turn.clone();
        Ok(Session {
            launched,
            thread_id,
            current_turn,
            opened: false,
        })
    }

    pub fn no_egress(&self, check: Check) -> CaseResult {
        let egress = self.fake.egress();
        check.that(egress.is_empty(), || {
            format!("Codex tried to reach the network under Cairn's config: {egress:?}")
        })
    }

    // WHY: under a ChatGPT login the remote-control loop dials chatgpt.com at start even while disabled;
    // only managed requirements or an internal daemon variable stop it.
    pub fn only_remote_control_egress(&self, check: Check) -> CaseResult {
        let egress = self.fake.egress();
        let other: Vec<&String> = egress
            .iter()
            .filter(|attempt| attempt.as_str() != "CONNECT chatgpt.com:443")
            .collect();
        check.that(other.is_empty(), || {
            format!("Codex tried to reach more than the remote-control backend under Cairn's config: {other:?} (all refused attempts: {egress:?})")
        })
    }

    pub fn stderr_tail(&self) -> String {
        let lines = self.tap.stderr.lock().unwrap();
        lines[lines.len().saturating_sub(15)..].join("\n")
    }
}

fn install_root(root: &Path) -> ManagedTool {
    ManagedTool::new(
        &CODEX,
        root.join("tools").join("codex"),
        root.join("bin"),
        Arc::new(RefusingSource),
        Arc::new(RefusingSource),
    )
}

// WHY: a hard link shares the staged package's inode, so copying onto an existing download would truncate the package.
fn stage(root: &Path, staged: &Path) -> Result<(), String> {
    let downloads = root.join("tools").join("codex").join("downloads");
    std::fs::create_dir_all(&downloads).map_err(|error| error.to_string())?;
    let archive = downloads.join(staged.file_name().ok_or("the staged package has no name")?);
    if archive.exists() || std::fs::hard_link(staged, &archive).is_ok() {
        return Ok(());
    }
    let partial = downloads.join(format!(".staging-{}", std::process::id()));
    std::fs::copy(staged, &partial).map_err(|error| error.to_string())?;
    std::fs::rename(&partial, &archive).map_err(|error| error.to_string())
}

fn with_install_lock(
    dir: &Path,
    install: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    let lock = dir.join("install.lock");
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock)
        {
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if Instant::now() > deadline {
                    return Err(format!("{} was held for ten minutes", lock.display()));
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(error) => return Err(format!("cannot take {}: {error}", lock.display())),
        }
    }
    let installed = install();
    let _ = std::fs::remove_file(&lock);
    installed
}

impl Drop for ContractEnv {
    fn drop(&mut self) {
        for server in self.servers.lock().unwrap().drain(..) {
            server.client.shutdown();
        }
    }
}
