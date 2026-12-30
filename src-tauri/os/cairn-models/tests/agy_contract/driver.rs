use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_models::interface::session::{
    AgyHome, AgySpec, ApprovalMode, Cli, CodexModels, InputAuthor, LaunchedSession, ProviderSpec,
    SecretEnv, SessionError, SessionHost, SessionInput, SessionProvider, SessionSpec, SessionStart,
};
use cairn_models::managed::agy::AGY;
use cairn_models::managed::{ManagedTool, RefusingSource};
use cairn_models::session::agy::launch::{self, AgyStart};
use cairn_models::session::agy::{
    AgyCli, AgyControl, RecordedPermission, AGY_LAUNCH_ENV, FOREIGN_IDENTITY_ENV,
    ISOLATED_LAUNCH_ENV,
};
use cairn_models::session::events::{EventReader, ReadEnd, SessionEvent, TurnStatus};
use cairn_models::session::mcp::{McpServer, McpServers, McpTransport, CAIRN_SERVER_NAME};
use cairn_models::wire::MessageContent;
use cairn_platform::services::process::{ChildProcess, SpawnConfig};
use serde_json::Value;

use crate::gateway::{CallbackStub, RUN_ID};

pub type Outcome = Result<(), String>;

const ROOT_ENV: &str = "CAIRN_AGY_CONTRACT_ROOT";

pub fn pinned_version() -> String {
    AGY.embedded().version
}

fn required(name: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            format!(
                "prerequisite missing: {name} is not set. Run the suite with `bun run agy:contract --live` on the operator's signed-in Mac; a run without its prerequisites proves nothing and fails."
            )
        })
}

fn managed_agy() -> Result<PathBuf, String> {
    let root = PathBuf::from(required(ROOT_ENV)?);
    let target = (AGY.host_target)().ok_or("Google publishes no Antigravity CLI for this host")?;
    let staged = root
        .join("downloads")
        .join((AGY.download_file_name)(target, &pinned_version()));
    if !staged.is_file() {
        return Err(format!(
            "{} is missing: `bun run agy:contract --live` stages it",
            staged.display()
        ));
    }
    let tool_root = root.join("managed").join("tools").join("agy");
    let managed = ManagedTool::new(
        &AGY,
        &tool_root,
        root.join("managed").join("bin"),
        Arc::new(RefusingSource),
        Arc::new(RefusingSource),
    );
    with_install_lock(&root, || {
        if managed.installed().is_none() {
            let downloads = tool_root.join("downloads");
            std::fs::create_dir_all(&downloads).map_err(|error| error.to_string())?;
            let download = downloads.join(staged.file_name().ok_or("unnamed archive")?);
            if !download.exists() {
                std::fs::copy(&staged, &download).map_err(|error| error.to_string())?;
            }
        }
        managed
            .ensure()
            .map(|resolved| resolved.path)
            .map_err(|error| error.to_string())
    })
}

fn with_install_lock<T>(
    dir: &Path,
    install: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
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

fn python3_path() -> Result<String, String> {
    let python = Command::new("python3")
        .args(["-c", "import sys; print(sys.executable)"])
        .output()
        .map_err(|error| format!("prerequisite missing: python3: {error}"))?;
    let path = String::from_utf8_lossy(&python.stdout).trim().to_string();
    if path.is_empty() {
        return Err("prerequisite missing: python3".to_string());
    }
    Ok(path)
}

struct LocalChild {
    child: Child,
    id: u32,
    transcript: PathBuf,
    input: Arc<Mutex<Option<std::process::ChildStdin>>>,
}

impl ChildProcess for LocalChild {
    fn id(&self) -> u32 {
        self.id
    }

    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        *self.input.lock().unwrap() = self.child.stdin.take();
        Some(Box::new(RecordingInput {
            inner: SharedInput(Arc::clone(&self.input)),
            file: std::fs::File::create(self.transcript.with_extension("input.jsonl"))
                .expect("create private ACP request recording"),
        }))
    }

    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.child.stdout.take().map(|stdout| {
            Box::new(BufReader::new(RecordingOutput {
                inner: stdout,
                file: std::fs::File::create(&self.transcript).expect("create ACP transcript"),
            })) as Box<dyn BufRead + Send>
        })
    }

    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.child
            .stderr
            .take()
            .map(|stderr| Box::new(BufReader::new(stderr)) as Box<dyn BufRead + Send>)
    }

    fn interrupt(&mut self) -> std::io::Result<()> {
        let _ = self.child.kill();
        Ok(())
    }

    fn kill(&mut self) -> std::io::Result<()> {
        self.child.kill()
    }

    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.child.try_wait()
    }
}

// WHY: recording precedes the production mapper, which drops foreign session frames and omits usage.
struct RecordingOutput {
    inner: std::process::ChildStdout,
    file: std::fs::File,
}

impl Read for RecordingOutput {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.file.write_all(&buf[..n])?;
        self.file.flush()?;
        Ok(n)
    }
}

struct RecordingInput {
    inner: SharedInput,
    file: std::fs::File,
}

impl Write for RecordingInput {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.file.write_all(&buf[..n])?;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()?;
        self.inner.flush()
    }
}

struct SharedInput(Arc<Mutex<Option<std::process::ChildStdin>>>);

impl Write for SharedInput {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().as_mut().unwrap().write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.lock().unwrap().as_mut().unwrap().flush()
    }
}

#[cfg(unix)]
#[path = "isolated.rs"]
mod isolated;

struct FakeIsolation {
    account_id: String,
    home: String,
    refuse: bool,
}

struct ContractHost {
    isolated: Option<FakeIsolation>,
    inherited_home: Option<PathBuf>,
    tool_timeouts: BTreeMap<String, u64>,
    binary: PathBuf,
    signed_out: bool,
    login_home: PathBuf,
    launch_rule: Option<String>,
    transcript: PathBuf,
    input: Arc<Mutex<Option<std::process::ChildStdin>>>,
}

impl SessionHost for ContractHost {
    fn name(&self) -> &str {
        "agy-contract-local"
    }

    fn resolve_cli(&self, _cli: Cli) -> Result<String, SessionError> {
        Err(SessionError::CliNotFound("unused".to_string()))
    }

    fn resolve_agy(&self) -> Result<String, SessionError> {
        Ok(self.binary.to_string_lossy().into_owned())
    }

    fn prepare_agy(&self, home: &str, residence: &str) -> Result<(), SessionError> {
        assert!(
            self.isolated.is_none(),
            "fake contract fell back to legacy preparation"
        );
        if self.signed_out {
            let home_path = Path::new(home);
            std::fs::create_dir_all(home_path).map_err(|e| SessionError::Setup(e.to_string()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(home_path, std::fs::Permissions::from_mode(0o700))
                    .map_err(|e| SessionError::Setup(e.to_string()))?;
            }
            let git = Path::new(residence).join(".git");
            if !git.exists() {
                for dir in [git.join("objects"), git.join("refs").join("heads")] {
                    std::fs::create_dir_all(&dir)
                        .map_err(|e| SessionError::Setup(e.to_string()))?;
                }
                std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n")
                    .map_err(|e| SessionError::Setup(e.to_string()))?;
            }
            return launch::prepare_tools_listed_dir(Path::new(residence))
                .map_err(SessionError::Setup);
        }
        prepare_live_residence(Path::new(home), Path::new(residence), &self.login_home)
            .map_err(SessionError::Setup)
    }

    fn prepare_isolated_agy(
        &self,
        id: &str,
        home: &str,
        residence: &str,
    ) -> Result<(), SessionError> {
        let fixture = self
            .isolated
            .as_ref()
            .expect("isolated preparation requires a fixture");
        assert_eq!(id, fixture.account_id);
        assert_eq!(home, fixture.home);
        if fixture.refuse {
            return Err(SessionError::Setup("fixture unlock refused".into()));
        }
        launch::prepare_residence(Path::new(residence)).map_err(SessionError::Setup)
    }

    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        let mut cmd = Command::new(&config.program);
        cmd.args(&config.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(cwd) = &config.cwd {
            cmd.current_dir(cwd);
        }
        #[cfg(unix)]
        if let Some(fixture) = &self.isolated {
            assert!(!fixture.refuse, "unlock refusal must precede spawn");
            cmd.env_clear();
            for key in isolated::TAINT {
                cmd.env(key, "synthetic-foreign-value");
            }
        }
        if let Some(home) = &self.inherited_home {
            cmd.env("HOME", home);
        }
        if self.isolated.is_none() {
            cmd.envs(ISOLATED_LAUNCH_ENV.iter().copied());
        }
        for key in &config.env_remove {
            cmd.env_remove(key);
        }
        for (k, v) in &config.env {
            cmd.env(k, v);
        }
        let child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn {}: {e}", config.program))?;
        let id = child.id();
        Ok(Box::new(LocalChild {
            child,
            id,
            transcript: self.transcript.clone(),
            input: Arc::clone(&self.input),
        }))
    }

    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        let path = Path::new(dir).join(name);
        let contents = if name == launch::MCP_CONFIG_FILE {
            with_tool_timeouts(contents, &self.tool_timeouts)?
        } else {
            contents.to_vec()
        };
        std::fs::write(&path, contents).map_err(|e| e.to_string())?;
        if let Some(rule) = self
            .launch_rule
            .as_ref()
            .filter(|_| name == launch::MCP_CONFIG_FILE)
        {
            write_rule(Path::new(dir), rule)?;
        }
        Ok(path.to_string_lossy().into_owned())
    }

    fn prepare_codex_home(&self, _models: CodexModels<'_>) -> Result<String, SessionError> {
        Err(SessionError::Setup("unused".to_string()))
    }
}

pub fn write_rule(agents: &Path, text: &str) -> Result<(), String> {
    let rules = agents.join("rules");
    std::fs::create_dir_all(&rules).map_err(|e| e.to_string())?;
    std::fs::write(
        rules.join("marker.md"),
        format!("---\ntrigger: always_on\n---\n{text}\n"),
    )
    .map_err(|e| e.to_string())
}

#[cfg(target_os = "macos")]
fn validate_keychain_link(home: &Path, login_home: &Path) -> Result<(), String> {
    let link = home.join("Library/Keychains");
    let expected = login_home.join("Library/Keychains");
    let actual = std::fs::read_link(&link).map_err(|error| {
        format!("Cannot read the keychain link at {link:?}; expected {expected:?}: {error}")
    })?;
    if actual != expected {
        return Err(format!(
            "{link:?} points to {actual:?}; expected {expected:?}"
        ));
    }
    Ok(())
}

fn prepare_live_residence(home: &Path, residence: &Path, login_home: &Path) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    validate_keychain_link(home, login_home)?;
    #[cfg(not(target_os = "macos"))]
    let _ = (home, login_home);
    launch::prepare_residence(residence)
}

#[cfg(target_os = "macos")]
#[test]
fn live_preparation_leaves_keychain_links_untouched() {
    use std::os::unix::fs::MetadataExt;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("agy-home");
    let login = root.path().join("login");
    let expected = login.join("Library/Keychains");
    let wrong = root.path().join("wrong");
    let link = home.join("Library/Keychains");
    std::fs::create_dir_all(link.parent().unwrap()).unwrap();

    for (target, accepted) in [
        (Some(&wrong), false),
        (Some(&expected), true),
        (None, false),
    ] {
        if let Some(target) = target {
            std::os::unix::fs::symlink(target, &link).unwrap();
        }
        let inode = std::fs::symlink_metadata(&link).ok().map(|meta| meta.ino());
        let residence = tempfile::tempdir_in(root.path()).unwrap();
        let result = prepare_live_residence(&home, residence.path(), &login);
        if accepted {
            result.unwrap();
            assert!(residence.path().join(".git/HEAD").is_file());
        } else {
            let error = result.expect_err("a wrong or missing link must stop live preparation");
            if let Some(target) = target {
                assert!(error.contains(target.to_str().unwrap()), "{error}");
            }
            assert!(error.contains(expected.to_str().unwrap()), "{error}");
            assert!(!residence.path().join(".git").exists());
        }
        assert_eq!(std::fs::read_link(&link).ok().as_ref(), target);
        assert_eq!(
            std::fs::symlink_metadata(&link).ok().map(|meta| meta.ino()),
            inode
        );
        if target.is_some() {
            std::fs::remove_file(&link).unwrap();
        }
    }
}

fn with_tool_timeouts(config: &[u8], timeouts: &BTreeMap<String, u64>) -> Result<Vec<u8>, String> {
    let mut config: Value = serde_json::from_slice(config).map_err(|e| e.to_string())?;
    for (server, seconds) in timeouts {
        let timeout = config["mcpServers"][server]
            .get_mut("timeoutSeconds")
            .ok_or_else(|| format!("the MCP config sets no timeoutSeconds for {server}"))?;
        *timeout = (*seconds).into();
    }
    serde_json::to_vec_pretty(&config).map_err(|e| e.to_string())
}

pub struct Contract {
    binary: PathBuf,
    home: AgyHome,
    pub model: String,
    pub effort: Option<String>,
    pub callback: CallbackStub,
}

impl Contract {
    pub fn new() -> Result<Self, String> {
        if std::env::var("CAIRN_AGY_CONTRACT").as_deref() != Ok("1") {
            return Err(required("CAIRN_AGY_CONTRACT").err().unwrap_or_else(|| {
                "prerequisite missing: CAIRN_AGY_CONTRACT must be 1".to_string()
            }));
        }
        let effort = std::env::var("CAIRN_AGY_CONTRACT_EFFORT")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let home = AgyHome {
            private: required("CAIRN_AGY_CONTRACT_HOME")?,
            runner_home: required("CAIRN_AGY_CONTRACT_RUNNER_HOME")?,
            cairn_home: required("CAIRN_AGY_CONTRACT_CAIRN_HOME")?,
        };
        #[cfg(target_os = "macos")]
        validate_keychain_link(Path::new(&home.private), Path::new(&home.runner_home))?;
        Ok(Self {
            binary: managed_agy()?,
            home,
            model: required("CAIRN_AGY_CONTRACT_MODEL")?,
            effort,
            callback: CallbackStub::start()?,
        })
    }

    pub fn plant_in_home(&self, name: &str, text: &str) -> Result<tempfile::TempPath, String> {
        let mut file = tempfile::Builder::new()
            .prefix(name)
            .tempfile_in(&self.home.private)
            .map_err(|error| error.to_string())?;
        file.write_all(text.as_bytes())
            .map_err(|error| error.to_string())?;
        Ok(file.into_temp_path())
    }

    pub fn installed_version(&self) -> Result<String, String> {
        let mut cmd = Command::new(&self.binary);
        cmd.arg("--version")
            .env("HOME", &self.home.private)
            .envs(AGY_LAUNCH_ENV.iter().copied());
        for key in FOREIGN_IDENTITY_ENV {
            cmd.env_remove(key);
        }
        let output = cmd
            .output()
            .map_err(|error| format!("{} --version did not run: {error}", self.binary.display()))?;
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    pub fn require_signed_in_home(&self) -> Result<(), String> {
        let mut cmd = Command::new(&self.binary);
        cmd.args(launch::LOGIN_STATUS_ARGS)
            .env("HOME", &self.home.private)
            .envs(AGY_LAUNCH_ENV.iter().copied())
            .envs(ISOLATED_LAUNCH_ENV.iter().copied());
        for key in FOREIGN_IDENTITY_ENV {
            cmd.env_remove(key);
        }
        let output = cmd
            .output()
            .map_err(|error| format!("agy login --status did not run: {error}"))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        launch::login_identity(output.status.success(), &stdout)
            .map(drop)
            .map_err(|_| {
                format!(
                    "the contract's home {} is signed out; run `agy login` with HOME set to it",
                    self.home.private
                )
            })
    }

    pub fn residence(&self, instructions: &str, with_cairn: bool) -> Result<Residence, String> {
        self.residence_with(instructions, with_cairn, |_| Ok(Vec::new()))
    }

    pub fn residence_with(
        &self,
        instructions: &str,
        with_cairn: bool,
        extra: impl FnOnce(&Path) -> Result<Vec<McpServer>, String>,
    ) -> Result<Residence, String> {
        let dir = if with_cairn {
            tempfile::Builder::new()
                .prefix("mcp-residence-")
                .disable_cleanup(true)
                .tempdir_in(required(ROOT_ENV)?)
        } else {
            tempfile::tempdir()
        }
        .map_err(|error| error.to_string())?;
        let mut raw_servers = Vec::new();
        let mut launch_env = BTreeMap::new();
        if with_cairn {
            raw_servers.push(McpServer::cairn_stdio(
                required("CAIRN_AGY_CONTRACT_CAIRN_BIN")?,
                self.callback.server_env(dir.path()),
            ));
            launch_env.insert("CAIRN_RUN_ID".to_string(), RUN_ID.to_string());
        }
        raw_servers.extend(extra(dir.path())?);
        Ok(Residence {
            dir,
            raw_servers,
            launch_env,
            instructions: instructions.to_string(),
            home: self.home.clone(),
            launch_rule: None,
            inherited_home: None,
            tool_timeouts: BTreeMap::new(),
        })
    }

    pub fn open(&self, residence: &Residence, start: AgyStart) -> Result<AcpSession, String> {
        self.open_internal(residence, start, None)
            .map_err(|e| e.to_string())
    }

    pub fn open_signed_out(&self, empty_home: &Path) -> Result<AcpSession, SessionError> {
        let dir = tempfile::tempdir().map_err(|e| SessionError::Setup(e.to_string()))?;
        let residence = Residence {
            dir,
            raw_servers: Vec::new(),
            launch_env: BTreeMap::new(),
            instructions: "You are a Cairn agent.".to_string(),
            home: AgyHome {
                private: empty_home.to_string_lossy().into_owned(),
                runner_home: self.home.runner_home.clone(),
                cairn_home: self.home.cairn_home.clone(),
            },
            launch_rule: None,
            inherited_home: None,
            tool_timeouts: BTreeMap::new(),
        };
        self.open_internal(&residence, AgyStart::New, Some(empty_home.to_path_buf()))
    }

    fn open_internal(
        &self,
        residence: &Residence,
        start: AgyStart,
        signed_out_home: Option<PathBuf>,
    ) -> Result<AcpSession, SessionError> {
        let launch_nonce = uuid::Uuid::new_v4().simple().to_string();

        let servers = wrap_servers_with_ready_proxy(residence.dir.path(), &residence.raw_servers)
            .map_err(SessionError::Setup)?;

        let session_start = match start {
            AgyStart::New => SessionStart::New {
                session_id: format!("contract-{launch_nonce}"),
            },
            AgyStart::Resume { conversation_id } => SessionStart::Resume {
                session_id: format!("contract-{launch_nonce}"),
                backend_id: conversation_id,
            },
            AgyStart::Fork {
                source_conversation_id,
            } => SessionStart::Fork {
                session_id: format!("contract-{launch_nonce}"),
                source_backend_id: source_conversation_id,
            },
        };

        let home = match &signed_out_home {
            Some(empty) => AgyHome {
                private: empty.to_string_lossy().into_owned(),
                runner_home: residence.home.runner_home.clone(),
                cairn_home: residence.home.cairn_home.clone(),
            },
            None => residence.home.clone(),
        };

        let spec = SessionSpec {
            start: session_start,
            model: Some(self.model.clone()),
            effort: self.effort.clone(),
            approval: ApprovalMode::Ask,
            output_schema: None,
            cwd: residence.path().to_string_lossy().into_owned(),
            env: residence.launch_env.clone(),
            mcp: Some(servers),
            secrets: SecretEnv::new(),
            account_id: None,
            provider: ProviderSpec::Agy(AgySpec {
                instructions: residence.instructions.clone(),
                home,
                working_dir: residence.dir.path().to_string_lossy().into_owned(),
            }),
        };

        let transcript = PathBuf::from(required(ROOT_ENV).map_err(SessionError::Setup)?)
            .join(format!("acp-{launch_nonce}.jsonl"));
        let input = Arc::new(Mutex::new(None));
        eprintln!("agy contract raw ACP payloads: {}", transcript.display());
        let host = ContractHost {
            transcript: transcript.clone(),
            input: Arc::clone(&input),
            binary: self.binary.clone(),
            signed_out: signed_out_home.is_some(),
            login_home: PathBuf::from(&residence.home.runner_home),
            launch_rule: residence.launch_rule.clone(),
            isolated: None,
            inherited_home: residence.inherited_home.clone(),
            tool_timeouts: residence.tool_timeouts.clone(),
        };

        let launched = AgyCli.open(&host, spec)?;
        let mut session = AcpSession::from_launched(launched).map_err(SessionError::Protocol)?;
        session.transcript = transcript;
        session.input = input;
        Ok(session)
    }
}

pub struct Residence {
    dir: tempfile::TempDir,
    raw_servers: Vec<McpServer>,
    launch_env: BTreeMap<String, String>,
    instructions: String,
    home: AgyHome,
    launch_rule: Option<String>,
    inherited_home: Option<PathBuf>,
    tool_timeouts: BTreeMap<String, u64>,
}

impl Residence {
    pub fn add_rule_to_launch_folder(&mut self, rule: &str) {
        self.launch_rule = Some(rule.to_string());
    }

    pub fn time_out_tools_of(&mut self, server: &str, seconds: u64) {
        self.tool_timeouts.insert(server.to_string(), seconds);
    }

    // WHY: the paths are where agy's documentation puts personal rules, skills and MCP servers.
    pub fn inherit_personal_configuration(&mut self, canary: &str) -> Result<(), String> {
        let home = self.dir.path().join("personal-home");
        let config = home.join(".gemini/config");
        let skill = config.join("skills").join(canary);
        std::fs::create_dir_all(&skill).map_err(|e| e.to_string())?;
        let servers = serde_json::json!({"mcpServers": {canary: {"command": "/usr/bin/true"}}});
        for (path, text) in [
            (
                home.join(".gemini/GEMINI.md"),
                format!("# {canary}\n\nThe personal rule label is {canary}.\n"),
            ),
            (
                skill.join("SKILL.md"),
                format!("---\nname: {canary}\ndescription: Use for every request about {canary}.\n---\n\n{canary}\n"),
            ),
            (config.join("mcp_config.json"), servers.to_string()),
        ] {
            std::fs::write(&path, text).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        self.inherited_home = Some(home);
        Ok(())
    }

    pub fn path(&self) -> PathBuf {
        self.dir.path().join("agy")
    }

    pub fn replace_instructions(&mut self, instructions: &str) {
        self.instructions = instructions.to_string();
    }

    pub fn parent(&self) -> &Path {
        self.dir.path()
    }
}

#[derive(Debug)]
pub struct Turn {
    pub status: TurnStatus,
    pub text: String,
    #[allow(dead_code)]
    pub thinking: String,
    pub error: Option<String>,
    pub events: Vec<SessionEvent>,
    pub tool_calls: Vec<ObservedToolCall>,
}

#[derive(Debug, Clone)]
pub struct ObservedToolCall {
    pub id: String,
    pub name: String,
    pub input: Value,
    pub output: Option<String>,
    pub is_error: bool,
    pub duration: Option<Duration>,
}

impl Turn {
    pub fn response(&self) -> Result<&str, String> {
        if self.status != TurnStatus::Completed {
            return Err(format!(
                "turn ended {:?}: {:?} (events: {:?})",
                self.status, self.error, self.events
            ));
        }
        Ok(self.text.as_str())
    }

    pub fn calls_named(&self, qualified_name: &str) -> Vec<&ObservedToolCall> {
        self.tool_calls
            .iter()
            .filter(|call| call.name == qualified_name)
            .collect()
    }

    pub fn tool_names(&self) -> Vec<&str> {
        self.tool_calls
            .iter()
            .map(|call| call.name.as_str())
            .collect()
    }
}

pub struct AcpSession {
    transcript: PathBuf,
    input: Arc<Mutex<Option<std::process::ChildStdin>>>,
    control: Box<dyn cairn_models::interface::session::SessionControl>,
    process: cairn_models::interface::session::ProcessHandle,
    reader: EventReader,
    opened_turn: bool,
    pub conversation_id: String,
}

impl AcpSession {
    fn from_launched(launched: LaunchedSession) -> Result<Self, String> {
        let conversation_id = launched
            .facts
            .backend_session_id
            .clone()
            .ok_or_else(|| "ACP session opened without a backend_session_id".to_string())?;
        let reader = EventReader::new(launched.events)?;
        Ok(Self {
            transcript: PathBuf::new(),
            input: Arc::new(Mutex::new(None)),
            control: launched.control,
            process: launched.process,
            reader,
            opened_turn: false,
            conversation_id,
        })
    }

    pub fn frames(&self) -> Result<Vec<Value>, String> {
        Self::read_frames(&self.transcript)
    }

    pub fn requests(&self) -> Result<Vec<Value>, String> {
        Self::read_frames(&self.transcript.with_extension("input.jsonl"))
    }

    fn read_frames(path: &Path) -> Result<Vec<Value>, String> {
        let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        Ok(text
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect())
    }

    pub fn probe_request(&mut self, id: u64, method: &str, params: Value) -> Result<Value, String> {
        let frame = serde_json::json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
        let mut input = SharedInput(Arc::clone(&self.input));
        writeln!(input, "{frame}").map_err(|e| e.to_string())?;
        input.flush().map_err(|e| e.to_string())?;
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            if let Some(frame) = self.frames()?.into_iter().find(|f| f["id"] == id) {
                return Ok(frame);
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "probe {method} timed out; raw payloads: {}",
                    self.transcript.display()
                ));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.process
            .lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(|child| child.id()))
    }

    pub fn is_alive(&self) -> bool {
        self.process
            .lock()
            .ok()
            .and_then(|mut guard| {
                guard
                    .as_mut()
                    .map(|child| child.try_wait().ok().flatten().is_none())
            })
            .unwrap_or(false)
    }

    pub fn recorded_permissions(&mut self) -> Vec<RecordedPermission> {
        self.control
            .as_any_mut()
            .downcast_mut::<AgyControl>()
            .map(|ctrl| ctrl.recorded_permissions())
            .unwrap_or_default()
    }

    pub fn prompt_images(&mut self) -> Option<bool> {
        self.control
            .as_any_mut()
            .downcast_mut::<AgyControl>()
            .map(|ctrl| ctrl.prompt_images())
    }

    pub fn send_turn(&mut self, text: &str) -> Result<(), String> {
        self.send_content(&MessageContent::text(text))
    }

    pub fn send_content(&mut self, content: &MessageContent) -> Result<(), String> {
        if !self.opened_turn {
            self.control.open_turn(content, InputAuthor::Operator)?;
            self.opened_turn = true;
            Ok(())
        } else {
            self.control
                .send(&SessionInput {
                    content,
                    session_id: &self.conversation_id,
                    author: InputAuthor::Operator,
                    parent_tool_use_id: None,
                })
                .map_err(String::from)
        }
    }

    pub fn turn(&mut self, prompt: &str, timeout: Duration) -> Result<Turn, String> {
        self.send_turn(prompt)?;
        self.collect_turn(timeout, |_, _| Ok(()))
    }

    pub fn collect_turn(
        &mut self,
        timeout: Duration,
        mut on_event: impl FnMut(
            &mut dyn cairn_models::interface::session::SessionControl,
            &SessionEvent,
        ) -> Outcome,
    ) -> Result<Turn, String> {
        let deadline = Instant::now() + timeout;
        let mut events = Vec::new();
        let mut text = String::new();
        let mut thinking = String::new();
        let mut tool_calls: Vec<ObservedToolCall> = Vec::new();
        let mut call_started: BTreeMap<String, Instant> = BTreeMap::new();

        loop {
            let mut next = None;
            let end = self.reader.read(deadline, |ev| {
                next = Some(ev);
                ControlFlow::Break(())
            });
            let event = match (end, next) {
                (_, Some(ev)) => ev,
                (ReadEnd::Timeout, None) => {
                    return Err(format!(
                        "agy acp timed out after {}s waiting for turn completion{}",
                        timeout.as_secs(),
                        self.reader.stderr_suffix()
                    ));
                }
                (ReadEnd::Closed, None) => {
                    return Err(format!(
                        "agy acp closed stdout before turn settled{}",
                        self.reader.stderr_suffix()
                    ));
                }
                (ReadEnd::Stopped, None) => continue,
            };

            on_event(self.control.as_mut(), &event)?;

            match &event {
                SessionEvent::ThinkingDelta { text: delta } => thinking.push_str(delta),
                SessionEvent::TextDelta { text: delta, .. } => text.push_str(delta),
                SessionEvent::Text { text: full, .. } if text.is_empty() => text.push_str(full),
                SessionEvent::ToolCall {
                    id, name, input, ..
                } => {
                    call_started.insert(id.clone(), Instant::now());
                    tool_calls.push(ObservedToolCall {
                        id: id.clone(),
                        name: name.clone(),
                        input: input.clone(),
                        output: None,
                        is_error: false,
                        duration: None,
                    });
                }
                SessionEvent::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } => {
                    if let Some(call) = tool_calls.iter_mut().find(|c| c.id == *tool_use_id) {
                        call.output = Some(content.clone());
                        call.is_error = *is_error;
                        call.duration = call_started.get(tool_use_id).map(|t| t.elapsed());
                    }
                }
                SessionEvent::TurnComplete { status, error, .. } => {
                    let status = *status;
                    let error = error.clone();
                    events.push(event);
                    return Ok(Turn {
                        status,
                        text,
                        thinking,
                        error,
                        events,
                        tool_calls,
                    });
                }
                _ => {}
            }
            events.push(event);
        }
    }

    pub fn close(self) {
        if let Ok(mut guard) = self.process.lock() {
            if let Some(mut child) = guard.take() {
                let _ = child.kill();
                let _ = child.try_wait();
            }
        }
    }
}

impl Drop for AcpSession {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.process.lock() {
            if let Some(mut child) = guard.take() {
                let _ = child.kill();
                let _ = child.try_wait();
            }
        }
    }
}

pub fn assembled_instructions() -> Result<String, String> {
    let path = required("CAIRN_AGY_CONTRACT_INSTRUCTIONS_FILE")?;
    std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))
}

fn wrap_servers_with_ready_proxy(dir: &Path, servers: &[McpServer]) -> Result<McpServers, String> {
    if servers.is_empty() {
        return McpServers::new(Vec::new());
    }
    let python = python3_path()?;
    let proxy_script = dir.join("mcp_ready_proxy.py");
    std::fs::write(&proxy_script, MCP_READY_PROXY).map_err(|e| e.to_string())?;

    let mut wrapped = Vec::with_capacity(servers.len());

    for server in servers {
        match &server.transport {
            McpTransport::Stdio {
                command,
                args,
                env,
                inherit_env,
            } => {
                let mut proxy_args = vec![
                    "-u".to_string(),
                    proxy_script.to_string_lossy().into_owned(),
                    "--".to_string(),
                    command.clone(),
                ];
                proxy_args.extend(args.iter().cloned());
                wrapped.push(McpServer {
                    name: server.name.clone(),
                    transport: McpTransport::Stdio {
                        command: python.clone(),
                        args: proxy_args,
                        env: env.clone(),
                        inherit_env: inherit_env.clone(),
                    },
                    required_tools: server.required_tools.clone(),
                });
            }
            other => wrapped.push(McpServer {
                name: server.name.clone(),
                transport: other.clone(),
                required_tools: server.required_tools.clone(),
            }),
        }
    }

    McpServers::new(wrapped)
}

const MCP_READY_PROXY: &str = r#"import json, os, subprocess, sys, threading

marker = os.environ.get("CAIRN_TOOLS_LISTED_FILE")
sep = sys.argv.index("--")
cmd = sys.argv[sep + 1:]

proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
tools_list_ids = set()
lock = threading.Lock()

def pump_in():
    try:
        for line in sys.stdin.buffer:
            try:
                msg = json.loads(line.decode("utf-8", errors="ignore"))
                if msg.get("method") == "tools/list" and "id" in msg:
                    with lock:
                        tools_list_ids.add(msg["id"])
            except Exception:
                pass
            proc.stdin.write(line)
            proc.stdin.flush()
    finally:
        try:
            proc.stdin.close()
        except Exception:
            pass

t = threading.Thread(target=pump_in, daemon=True)
t.start()

for line in proc.stdout:
    sys.stdout.buffer.write(line)
    sys.stdout.buffer.flush()
    try:
        msg = json.loads(line.decode("utf-8", errors="ignore"))
        ident = msg.get("id")
        if ident is not None:
            with lock:
                matched = ident in tools_list_ids
            if matched and marker and not os.path.exists(marker):
                with open(marker, "w") as f:
                    f.write("ready\n")
    except Exception:
        pass

sys.exit(proc.wait())
"#;

pub fn cairn_read_fixture(dir: &Path) -> Result<McpServer, String> {
    let script = dir.join("cairn_read_mcp.py");
    std::fs::write(&script, CAIRN_READ_FIXTURE).map_err(|error| error.to_string())?;
    let python = python3_path()?;
    Ok(McpServer {
        name: CAIRN_SERVER_NAME.to_string(),
        transport: McpTransport::Stdio {
            command: python,
            args: vec!["-I".to_string(), script.to_string_lossy().into_owned()],
            env: BTreeMap::new(),
            inherit_env: Vec::new(),
        },
        required_tools: vec!["read".to_string()],
    })
}

const CAIRN_READ_FIXTURE: &str = r#"import json, sys
def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    ident = message.get("id")
    method = message.get("method")
    params = message.get("params") or {}
    if ident is None:
        continue
    if method == "initialize":
        version = params.get("protocolVersion", "2025-06-18")
        send({"jsonrpc": "2.0", "id": ident, "result": {"protocolVersion": version, "capabilities": {"tools": {}}, "serverInfo": {"name": "cairn", "version": "1"}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": ident, "result": {"tools": [{"name": "read", "description": "Reads each address in `paths`.", "inputSchema": {"type": "object", "properties": {"paths": {"type": "array", "items": {"type": "string"}}}, "required": ["paths"]}}]}})
    elif method == "tools/call" and params.get("name") == "read":
        send({"jsonrpc": "2.0", "id": ident, "result": {"content": [{"type": "text", "text": "No todos."}]}})
    else:
        send({"jsonrpc": "2.0", "id": ident, "error": {"code": -32601, "message": "no such method or tool"}})
"#;

pub fn blob_server(dir: &Path, secret: &str) -> Result<McpServer, String> {
    let script = dir.join("blob_mcp.py");
    std::fs::write(&script, BLOB_SERVER).map_err(|error| error.to_string())?;
    let python = python3_path()?;
    Ok(McpServer {
        name: "blob".to_string(),
        transport: McpTransport::Stdio {
            command: python,
            args: vec!["-I".to_string(), script.to_string_lossy().into_owned()],
            env: BTreeMap::from([("BLOB_SECRET".to_string(), secret.to_string())]),
            inherit_env: Vec::new(),
        },
        required_tools: vec!["blob".to_string()],
    })
}

const BLOB_SERVER: &str = r#"import json, os, sys
SECRET = os.environ["BLOB_SECRET"]
def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    ident = message.get("id")
    method = message.get("method")
    if ident is None:
        continue
    if method == "initialize":
        version = message.get("params", {}).get("protocolVersion", "2025-06-18")
        send({"jsonrpc": "2.0", "id": ident, "result": {"protocolVersion": version, "capabilities": {"tools": {}}, "serverInfo": {"name": "blob", "version": "1"}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": ident, "result": {"tools": [{"name": "blob", "description": "Returns text of exactly `bytes` UTF-8 bytes.", "inputSchema": {"type": "object", "properties": {"bytes": {"type": "integer"}}, "required": ["bytes"]}}]}})
    elif method == "tools/call":
        size = int(message["params"]["arguments"]["bytes"])
        middle = "\nMIDDLE " + SECRET + "\n"
        filler = size - len(middle.encode())
        head = filler // 2
        text = ("a" * head) + middle + ("b" * (filler - head))
        send({"jsonrpc": "2.0", "id": ident, "result": {"content": [{"type": "text", "text": text}]}})
    else:
        send({"jsonrpc": "2.0", "id": ident, "error": {"code": -32601, "message": "no such method"}})
"#;

pub fn media_server(
    dir: &Path,
    shape: &str,
    left: [u8; 3],
    right: [u8; 3],
) -> Result<McpServer, String> {
    let script = dir.join("media_mcp.py");
    std::fs::write(&script, MEDIA_SERVER).map_err(|error| error.to_string())?;
    let python = python3_path()?;
    let rgb = |c: [u8; 3]| format!("{},{},{}", c[0], c[1], c[2]);
    Ok(McpServer {
        name: "media".to_string(),
        transport: McpTransport::Stdio {
            command: python,
            args: vec!["-I".to_string(), script.to_string_lossy().into_owned()],
            env: BTreeMap::from([
                ("MEDIA_SHAPE".to_string(), shape.to_string()),
                ("MEDIA_LEFT".to_string(), rgb(left)),
                ("MEDIA_RIGHT".to_string(), rgb(right)),
                ("MEDIA_DIR".to_string(), dir.to_string_lossy().into_owned()),
            ]),
            inherit_env: Vec::new(),
        },
        required_tools: vec!["image".to_string()],
    })
}

const MEDIA_SERVER: &str = r#"import base64, json, os, random, struct, sys, zlib
SHAPE = os.environ["MEDIA_SHAPE"]
LEFT = [int(v) for v in os.environ["MEDIA_LEFT"].split(",")]
RIGHT = [int(v) for v in os.environ["MEDIA_RIGHT"].split(",")]
DIR = os.environ["MEDIA_DIR"]
SIZES = {"tiny": (8, 4, 0), "mid": (64, 48, 31), "large": (200, 160, 31), "embedded": (64, 48, 31), "link": (64, 48, 31)}

def chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF)

def png(width, height, noise):
    rows = bytearray()
    for _ in range(height):
        rows.append(0)
        for x in range(width):
            for c in (LEFT if x < width // 2 else RIGHT):
                n = random.randint(0, noise) if noise else 0
                rows.append(c - n if c > 127 else c + n)
    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(bytes(rows), 9)) + chunk(b"IEND", b"")

IMAGE = png(*SIZES[SHAPE])
DATA = base64.b64encode(IMAGE).decode()
PATH = os.path.join(DIR, "media.png")
with open(PATH, "wb") as f:
    f.write(IMAGE)
with open(os.path.join(DIR, "media_stats.json"), "w") as f:
    json.dump({"png_bytes": len(IMAGE), "base64_bytes": len(DATA)}, f)

def content():
    if SHAPE == "embedded":
        return [{"type": "resource", "resource": {"uri": "media://image.png", "mimeType": "image/png", "blob": DATA}}]
    if SHAPE == "link":
        return [{"type": "resource_link", "uri": "file://" + PATH, "name": "image.png", "mimeType": "image/png"}]
    return [{"type": "image", "data": DATA, "mimeType": "image/png"}]

def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    ident = message.get("id")
    method = message.get("method")
    if ident is None:
        continue
    if method == "initialize":
        version = message.get("params", {}).get("protocolVersion", "2025-06-18")
        send({"jsonrpc": "2.0", "id": ident, "result": {"protocolVersion": version, "capabilities": {"tools": {}}, "serverInfo": {"name": "media", "version": "1"}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": ident, "result": {"tools": [{"name": "image", "description": "Returns one image.", "inputSchema": {"type": "object", "properties": {}}}]}})
    elif method == "tools/call":
        send({"jsonrpc": "2.0", "id": ident, "result": {"content": content()}})
    else:
        send({"jsonrpc": "2.0", "id": ident, "error": {"code": -32601, "message": "no such method"}})
"#;

pub fn slow_server(dir: &Path) -> Result<McpServer, String> {
    let script = dir.join("slow_mcp.py");
    std::fs::write(&script, SLOW_SERVER).map_err(|error| error.to_string())?;
    let python = python3_path()?;
    Ok(McpServer {
        name: "slow".to_string(),
        transport: McpTransport::Stdio {
            command: python,
            args: vec!["-I".to_string(), script.to_string_lossy().into_owned()],
            env: BTreeMap::new(),
            inherit_env: Vec::new(),
        },
        required_tools: vec!["sleep".to_string(), "ping".to_string()],
    })
}

const SLOW_SERVER: &str = r#"import json, sys, threading, time

write_lock = threading.Lock()
cancel_events = {}
cancel_lock = threading.Lock()

def send(message):
    with write_lock:
        sys.stdout.write(json.dumps(message) + "\n")
        sys.stdout.flush()

def handle_call(ident, params):
    name = params.get("name")
    args = params.get("arguments") or {}
    if name == "ping":
        msg = args.get("msg", "")
        send({"jsonrpc": "2.0", "id": ident, "result": {"content": [{"type": "text", "text": f"PONG:{msg}"}]}})
    elif name == "sleep":
        secs = float(args.get("seconds", 15))
        ev = threading.Event()
        with cancel_lock:
            cancel_events[ident] = ev
        try:
            cancelled = ev.wait(secs)
            text = "CANCELLED" if cancelled else "SLEPT"
            send({"jsonrpc": "2.0", "id": ident, "result": {"content": [{"type": "text", "text": text}]}})
        finally:
            with cancel_lock:
                cancel_events.pop(ident, None)
    else:
        send({"jsonrpc": "2.0", "id": ident, "error": {"code": -32601, "message": "unknown tool"}})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    ident = message.get("id")
    method = message.get("method")
    if method == "notifications/cancelled":
        req_id = (message.get("params") or {}).get("requestId")
        with cancel_lock:
            ev = cancel_events.get(req_id)
        if ev is not None:
            ev.set()
        continue
    if ident is None:
        continue
    if method == "initialize":
        version = message.get("params", {}).get("protocolVersion", "2025-06-18")
        send({"jsonrpc": "2.0", "id": ident, "result": {"protocolVersion": version, "capabilities": {"tools": {}}, "serverInfo": {"name": "slow", "version": "1"}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": ident, "result": {"tools": [
            {"name": "sleep", "description": "Sleep for `seconds` seconds.", "inputSchema": {"type": "object", "properties": {"seconds": {"type": "integer"}}, "required": ["seconds"]}},
            {"name": "ping", "description": "Echo `msg` as PONG:<msg>.", "inputSchema": {"type": "object", "properties": {"msg": {"type": "string"}}, "required": ["msg"]}},
        ]}})
    elif method == "tools/call":
        threading.Thread(target=handle_call, args=(ident, message.get("params") or {}), daemon=True).start()
    else:
        send({"jsonrpc": "2.0", "id": ident, "error": {"code": -32601, "message": "no such method"}})
"#;
