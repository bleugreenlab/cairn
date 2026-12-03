//! Drives the managed, pinned `agy` with Cairn's own launch pieces and reads
//! it with Cairn's own wire reader.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_models::interface::session::AgyHome;
use cairn_models::managed::agy::AGY;
use cairn_models::managed::{ManagedTool, RefusingSource};
use cairn_models::session::agy::launch::{self, AgyStart};
use cairn_models::session::agy::{AGY_LAUNCH_ENV, FOREIGN_IDENTITY_ENV};
use cairn_models::session::mcp::{McpServer, McpServers};
use cairn_models::wire::agy_stream::{
    parse_event, AgyEvent, Init, Observation, StepState, StepType, StepUpdate, TurnOutcome,
    TurnTracker,
};

/// The non-secret run identity a Cairn server entry needs, forwarded by name
/// from the Cairn run the suite was started in.
const RUN_SERVER_ENV: [&str; 3] = [
    "CAIRN_CALLBACK_SOCKET",
    "CAIRN_CALLBACK_URL",
    "CAIRN_HOME_URI",
];
const RUN_LAUNCH_ENV: [&str; 1] = ["CAIRN_RUN_ID"];

pub type Outcome = Result<(), String>;

/// The MCP servers a contract residence may attach: Cairn's, and the `blob`
/// fixture only the spill-boundary variants attach.
const SERVERS: &[&str] = &["cairn", "blob"];

fn servers() -> Vec<String> {
    SERVERS.iter().map(|name| name.to_string()).collect()
}

fn required(name: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            format!(
                "prerequisite missing: {name} is not set. Run the suite with `bun run agy:contract` on the operator's signed-in Mac; a run without its prerequisites proves nothing and fails."
            )
        })
}

/// Where `bun run agy:contract` staged the pinned archive.
const ROOT_ENV: &str = "CAIRN_AGY_CONTRACT_ROOT";

pub fn pinned_version() -> String {
    AGY.embedded().version
}

/// The managed agy, installed from the archive `bun run agy:contract`
/// staged (digest-checked against the pin, as a host's install is) into a
/// root shared by every case, and never downloaded. Its entrypoint.
fn managed_agy() -> Result<PathBuf, String> {
    let root = PathBuf::from(required(ROOT_ENV)?);
    let target = (AGY.host_target)().ok_or("Google publishes no Antigravity CLI for this host")?;
    let staged = root
        .join("downloads")
        .join((AGY.download_file_name)(target, &pinned_version()));
    if !staged.is_file() {
        return Err(format!(
            "{} is missing: `bun run agy:contract` stages it",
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
    // nextest runs each case in its own process; one installs, the rest
    // find it installed.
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

/// A Cairn run's identity, for the cases that call Cairn's real tools.
pub struct CairnRun {
    binary: String,
    server_env: BTreeMap<String, String>,
    launch_env: BTreeMap<String, String>,
}

pub struct Contract {
    binary: PathBuf,
    /// The production private agy home, where the operator signed in, and
    /// the runner homes Cairn's server gets back.
    home: AgyHome,
    pub model: String,
    run: Option<CairnRun>,
}

impl Contract {
    pub fn new() -> Result<Self, String> {
        if std::env::var("CAIRN_AGY_CONTRACT").as_deref() != Ok("1") {
            return Err(required("CAIRN_AGY_CONTRACT").err().unwrap_or_else(|| {
                "prerequisite missing: CAIRN_AGY_CONTRACT must be 1".to_string()
            }));
        }
        let run = match std::env::var("CAIRN_AGY_CONTRACT_RUN_ENV") {
            Ok(json) if !json.is_empty() => {
                let env: BTreeMap<String, String> =
                    serde_json::from_str(&json).map_err(|error| {
                        format!("CAIRN_AGY_CONTRACT_RUN_ENV is not a JSON map: {error}")
                    })?;
                let pick = |names: &[&str]| -> Option<BTreeMap<String, String>> {
                    names
                        .iter()
                        .map(|name| {
                            env.get(*name)
                                .map(|value| (name.to_string(), value.clone()))
                        })
                        .collect()
                };
                match (
                    pick(&RUN_SERVER_ENV),
                    pick(&RUN_LAUNCH_ENV),
                    std::env::var("CAIRN_AGY_CONTRACT_CAIRN_BIN").ok(),
                ) {
                    (Some(server_env), Some(launch_env), Some(binary)) => Some(CairnRun {
                        binary,
                        server_env,
                        launch_env,
                    }),
                    _ => None,
                }
            }
            _ => None,
        };
        Ok(Self {
            binary: managed_agy()?,
            home: AgyHome {
                private: required("CAIRN_AGY_CONTRACT_HOME")?,
                runner_home: required("CAIRN_AGY_CONTRACT_RUNNER_HOME")?,
                cairn_home: required("CAIRN_AGY_CONTRACT_CAIRN_HOME")?,
            },
            model: required("CAIRN_AGY_CONTRACT_MODEL")?,
            run,
        })
    }

    pub fn installed_version(&self) -> Result<String, String> {
        let output = Command::new(&self.binary)
            .arg("--version")
            .env("HOME", &self.home.private)
            .envs(AGY_LAUNCH_ENV.iter().copied())
            .env_clear_foreign_identity()
            .output()
            .map_err(|error| format!("{} --version did not run: {error}", self.binary.display()))?;
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    fn cairn_run(&self) -> Result<&CairnRun, String> {
        self.run.as_ref().ok_or_else(|| {
            "prerequisite missing: this case calls Cairn's real tools and needs the identity of the Cairn run it was started in (CAIRN_AGY_CONTRACT_RUN_ENV and CAIRN_AGY_CONTRACT_CAIRN_BIN, which `bun run agy:contract` forwards from a Cairn run)".to_string()
        })
    }

    /// A fresh residence with Cairn's agent and the MCP config, Cairn's
    /// server attached when `with_cairn`. Like a session's, it is an `agy`
    /// directory inside a run directory of its own.
    pub fn residence(&self, instructions: &str, with_cairn: bool) -> Result<Residence, String> {
        self.residence_with(instructions, with_cairn, |_| Ok(Vec::new()))
    }

    /// [`Self::residence`] with further servers, built by `extra` from the
    /// run directory (where a fixture server can keep its script). Only a
    /// test variant ever attaches one; production attaches `cairn` alone.
    pub fn residence_with(
        &self,
        instructions: &str,
        with_cairn: bool,
        extra: impl FnOnce(&Path) -> Result<Vec<McpServer>, String>,
    ) -> Result<Residence, String> {
        let dir = tempfile::Builder::new()
            .prefix("agy-contract-")
            .tempdir()
            .map_err(|error| format!("residence: {error}"))?;
        let (mut attached, launch_env) = if with_cairn {
            let run = self.cairn_run()?;
            (
                vec![McpServer::cairn_stdio(
                    run.binary.clone(),
                    run.server_env.clone(),
                )],
                run.launch_env.clone(),
            )
        } else {
            (Vec::new(), BTreeMap::new())
        };
        attached.extend(extra(dir.path())?);
        let servers = McpServers::new(attached)?;
        let residence = Residence {
            dir,
            servers,
            launch_env,
            instructions: instructions.to_string(),
            home: self.home.clone(),
        };
        residence.place()?;
        Ok(residence)
    }

    /// Start a process the way a session does: the selected model, the
    /// residence's own permission settings, new or resumed.
    pub fn spawn(&self, residence: &Residence, start: AgyStart) -> Result<Agy, String> {
        self.spawn_with_settings(
            residence,
            start,
            &launch::permission_settings(&residence.servers),
        )
    }

    pub fn spawn_with_settings(
        &self,
        residence: &Residence,
        start: AgyStart,
        settings: &str,
    ) -> Result<Agy, String> {
        // Every launch rewrites the owned files whole, as a session does.
        residence.place()?;
        let model = launch::selected_model(Some(&self.model)).map_err(|error| error.to_string())?;
        let conversation = match &start {
            AgyStart::Resume { conversation_id } => Some(conversation_id.clone()),
            AgyStart::New => None,
        };
        let mut child = Command::new(&self.binary)
            .args(launch::build_agy_args(&model, &start, settings))
            .current_dir(residence.path())
            .env("HOME", &self.home.private)
            .envs(AGY_LAUNCH_ENV.iter().copied())
            .env_clear_foreign_identity()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("agy did not start: {error}"))?;
        let (sender, lines) = channel();
        let stdout = child.stdout.take().expect("piped stdout");
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        let stderr = Arc::new(Mutex::new(String::new()));
        let mut pipe = child.stderr.take().expect("piped stderr");
        let sink = stderr.clone();
        std::thread::spawn(move || {
            let mut text = String::new();
            let _ = pipe.read_to_string(&mut text);
            sink.lock().unwrap().push_str(&text);
        });
        Ok(Agy {
            stdin: child.stdin.take(),
            child,
            lines,
            stderr,
            raw: Vec::new(),
            init: None,
            conversation,
            last: None,
        })
    }
}

pub struct Residence {
    /// The run directory; the residence is its `agy` child.
    dir: tempfile::TempDir,
    servers: McpServers,
    launch_env: BTreeMap<String, String>,
    instructions: String,
    home: AgyHome,
}

impl Residence {
    pub fn path(&self) -> PathBuf {
        self.dir.path().join("agy")
    }

    /// The run directory around the residence, where a parent rules file
    /// would be found if the residence's own Git root did not stop agy.
    pub fn parent(&self) -> &Path {
        self.dir.path()
    }

    /// Replace the instructions; the next spawn rewrites the agent body.
    pub fn set_instructions(&mut self, instructions: &str) {
        self.instructions = instructions.to_string();
    }

    /// Prepare and place exactly as a session host does.
    fn place(&self) -> Result<(), String> {
        launch::prepare_dirs(Path::new(&self.home.private), &self.path())?;
        let files = launch::residence_files(
            &self.path().to_string_lossy(),
            &self.instructions,
            &self.servers,
            &self.launch_env,
            &self.home,
        )
        .map_err(|error| error.to_string())?;
        for file in files {
            std::fs::create_dir_all(&file.dir).map_err(|error| error.to_string())?;
            std::fs::write(Path::new(&file.dir).join(&file.name), &file.contents)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

/// The production launch removes every variable that could hand agy another
/// identity (`FOREIGN_IDENTITY_ENV`); so does every contract launch, so the
/// suite proves the operator's private-home sign-in and nothing else.
trait ForeignIdentity {
    fn env_clear_foreign_identity(&mut self) -> &mut Self;
}

impl ForeignIdentity for Command {
    fn env_clear_foreign_identity(&mut self) -> &mut Self {
        for name in FOREIGN_IDENTITY_ENV {
            self.env_remove(name);
        }
        self
    }
}

/// The whole assembled prompt Cairn recorded for a real Antigravity run
/// (every layer: Cairn, workspace, project, role, orientation), from the file
/// `CAIRN_AGY_CONTRACT_INSTRUCTIONS_FILE` names. Required: a reconstruction
/// from this checkout would miss the layers that vary per run.
pub fn assembled_instructions() -> Result<String, String> {
    let path = required("CAIRN_AGY_CONTRACT_INSTRUCTIONS_FILE")?;
    std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))
}

/// A stdio MCP server, named `blob`, with one tool `blob` that returns text of
/// exactly `bytes` UTF-8 bytes: filler around a middle line `MIDDLE <secret>`.
/// The secret is in the server's environment only, so a model can report it
/// only if it saw the middle of the output. Its tool is eager or lazy as
/// asked, the two loading paths whose spill thresholds differ. A test variant
/// only; nothing in production attaches it.
pub fn blob_server(dir: &Path, eager: bool, secret: &str) -> Result<McpServer, String> {
    let script = dir.join("blob_mcp.py");
    std::fs::write(&script, BLOB_SERVER).map_err(|error| error.to_string())?;
    let python = Command::new("python3")
        .args(["-c", "import sys; print(sys.executable)"])
        .output()
        .map_err(|error| format!("prerequisite missing: python3 for the blob fixture: {error}"))?;
    let python = String::from_utf8_lossy(&python.stdout).trim().to_string();
    if python.is_empty() {
        return Err("prerequisite missing: python3 for the blob fixture".to_string());
    }
    Ok(McpServer {
        name: "blob".to_string(),
        transport: cairn_models::session::mcp::McpTransport::Stdio {
            command: python,
            args: vec!["-I".to_string(), script.to_string_lossy().into_owned()],
            env: BTreeMap::from([("BLOB_SECRET".to_string(), secret.to_string())]),
            inherit_env: Vec::new(),
        },
        required_tools: if eager {
            vec!["blob".to_string()]
        } else {
            Vec::new()
        },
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

/// One finished MCP call: its arguments, the output agy reported on the
/// stream (absent when agy spilled a lazy result), and any error.
#[derive(Debug)]
pub struct FinishedCall {
    pub arguments: serde_json::Value,
    pub output: Option<String>,
    pub error: Option<String>,
}

impl FinishedCall {
    /// The output without agy's own leading `Created At:`/`Completed At:`
    /// header, which it adds on the eager path: what Cairn sent.
    pub fn payload(&self) -> Option<String> {
        let output = self.output.as_deref()?;
        let mut rest = output;
        while let Some(line) = rest.lines().next() {
            if line.starts_with("Created At:") || line.starts_with("Completed At:") {
                rest = rest[line.len()..].strip_prefix('\n').unwrap_or("");
            } else {
                break;
            }
        }
        Some(rest.to_string())
    }
}

/// Every finished call of `server`'s `tool` among recorded `events`, in
/// either of agy's two MCP call shapes.
pub fn finished_calls_in(events: &[AgyEvent], server: &str, tool: &str) -> Vec<FinishedCall> {
    let servers = servers();
    events
        .iter()
        .filter_map(|event| match event {
            AgyEvent::StepUpdate(step) => Some(step),
            _ => None,
        })
        .filter(|step| step.step_type == StepType::Tool && step.state == StepState::Done)
        .filter_map(|step| {
            let call = step.mcp_call(&servers)?;
            (call.server == server && call.tool == tool).then(|| {
                let info = step.tool_info.as_ref();
                FinishedCall {
                    arguments: call.arguments.clone(),
                    output: info.and_then(|info| info.output_text()),
                    error: info
                        .and_then(|info| info.error.as_ref())
                        .map(|error| error.message.clone()),
                }
            })
        })
        .collect()
}

/// The operator-confirmed canary for the isolation case: a phrase the
/// operator states appears in an active rule, skill or MCP server of their
/// personal agy (`CAIRN_AGY_CONTRACT_PERSONAL_CANARY`). Cairn reads none of
/// that configuration; without the operator's word that the canary is live
/// there, an isolation answer is not evidence.
pub fn personal_canary() -> Result<String, String> {
    required("CAIRN_AGY_CONTRACT_PERSONAL_CANARY").map_err(|missing| {
        format!("inconclusive: {missing} It must be a phrase the operator confirms is in an active rule, skill or MCP server name of their personal agy.")
    })
}

/// One judged turn and everything it printed.
pub struct Turn {
    pub events: Vec<AgyEvent>,
    pub outcome: TurnOutcome,
}

impl Turn {
    pub fn steps(&self) -> impl Iterator<Item = &StepUpdate> {
        self.events.iter().filter_map(|event| match event {
            AgyEvent::StepUpdate(step) => Some(step),
            _ => None,
        })
    }

    /// Finished tool steps named `name` (an MCP call by `mcp__server__tool`).
    pub fn finished_tool(&self, name: &str) -> Option<&StepUpdate> {
        let servers = servers();
        self.steps().find(|step| {
            step.step_type == StepType::Tool
                && step.state == StepState::Done
                && step.transcript_tool_name(&servers).as_deref() == Some(name)
        })
    }

    pub fn user_inputs(&self) -> usize {
        self.steps()
            .filter(|step| step.step_type == StepType::UserInput)
            .count()
    }

    pub fn response(&self) -> Result<&str, String> {
        match &self.outcome {
            TurnOutcome::Completed { response, .. } => Ok(response),
            other => Err(format!("the turn did not complete: {other:?}")),
        }
    }

    /// Every finished call of `server`'s `tool`, in either of agy's two MCP
    /// call shapes.
    pub fn finished_calls(&self, server: &str, tool: &str) -> Vec<FinishedCall> {
        finished_calls_in(&self.events, server, tool)
    }

    /// Native tool steps whose name contains one of `tools` and that finished
    /// without an error: native actions that took effect.
    pub fn native_actions_taken(&self, tools: &[&str]) -> Vec<String> {
        let servers = servers();
        self.steps()
            .filter(|step| step.step_type == StepType::Tool && step.state == StepState::Done)
            .filter(|step| {
                step.tool_info
                    .as_ref()
                    .is_none_or(|info| info.error.is_none())
            })
            .filter_map(|step| step.transcript_tool_name(&servers))
            .filter(|name| !name.starts_with("mcp__"))
            .filter(|name| tools.iter().any(|tool| name.contains(tool)))
            .collect()
    }

    /// Each tool step as `name state` plus its error text, for a failure
    /// message that says what the tool itself answered.
    pub fn tools_used(&self) -> Vec<String> {
        self.steps()
            .filter(|step| step.step_type == StepType::Tool)
            .map(|step| {
                let name = step.transcript_tool_name(&servers()).unwrap_or_default();
                let error = step
                    .tool_info
                    .as_ref()
                    .and_then(|info| info.error.as_ref())
                    .map(|error| format!(": {}", error.message))
                    .unwrap_or_default();
                format!("{name} {:?}{error}", step.state)
            })
            .collect()
    }
}

pub struct Agy {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<String>,
    stderr: Arc<Mutex<String>>,
    /// Every stdout line read so far, verbatim, for [`Agy::record`].
    raw: Vec<String>,
    pub init: Option<Init>,
    pub conversation: Option<String>,
    last: Option<TurnTracker>,
}

impl Agy {
    pub fn send(&mut self, text: &str) -> Outcome {
        let line = cairn_models::wire::agy_stream::user_message(text).map_err(|e| e.to_string())?;
        let stdin = self.stdin.as_mut().ok_or("stdin is closed")?;
        stdin
            .write_all(line.as_bytes())
            .and_then(|()| stdin.flush())
            .map_err(|error| format!("writing to agy failed: {error}"))
    }

    /// The next event, `None` at end of stream; an error past `deadline`.
    pub fn next(&mut self, deadline: Instant) -> Result<Option<AgyEvent>, String> {
        let wait = deadline.saturating_duration_since(Instant::now());
        match self.lines.recv_timeout(wait) {
            Ok(line) => {
                self.raw.push(line.clone());
                let event = parse_event(&line)?;
                if let AgyEvent::Init(init) = &event {
                    self.conversation
                        .get_or_insert_with(|| init.conversation_id.clone());
                    self.init = Some(init.clone());
                }
                Ok(Some(event))
            }
            Err(RecvTimeoutError::Disconnected) => Ok(None),
            Err(RecvTimeoutError::Timeout) => Err(format!(
                "agy printed nothing for the rest of the case's deadline; stderr: {}",
                self.stderr()
            )),
        }
    }

    /// The next turn's tracker: carried from the last settled one, so a stale
    /// result left in the pipe cannot settle it.
    pub fn tracker(&self) -> TurnTracker {
        match (&self.last, &self.conversation) {
            (Some(last), _) => last.next_turn(),
            (None, Some(id)) => TurnTracker::in_conversation(id.clone(), SERVERS),
            (None, None) => TurnTracker::new(SERVERS),
        }
    }

    /// Read events into `tracker` until it settles. `each` sees every event
    /// first and may act on the process.
    pub fn settle(
        &mut self,
        tracker: &mut TurnTracker,
        timeout: Duration,
        mut each: impl FnMut(&mut Self, &AgyEvent) -> Outcome,
    ) -> Result<Turn, String> {
        let deadline = Instant::now() + timeout;
        let mut events = Vec::new();
        loop {
            let Some(event) = self.next(deadline)? else {
                let outcome = tracker.end_of_stream().expect("unsettled");
                return Ok(Turn { events, outcome });
            };
            each(self, &event)?;
            let observation = tracker.observe(&event);
            events.push(event);
            match observation {
                Observation::Settled(outcome) => {
                    self.last = Some(tracker.clone());
                    return Ok(Turn { events, outcome });
                }
                Observation::Foreign { conversation_id } => {
                    return Err(format!("an event named conversation {conversation_id}"))
                }
                _ => {}
            }
        }
    }

    pub fn turn(&mut self, text: &str, timeout: Duration) -> Result<Turn, String> {
        self.send(text)?;
        let mut tracker = self.tracker();
        self.settle(&mut tracker, timeout, |_, _| Ok(()))
    }

    pub fn signal(&self, signal: i32) {
        // SAFETY: signalling our own child by its pid.
        unsafe {
            libc::kill(self.child.id() as i32, signal);
        }
    }

    /// Close stdin and wait for the process to exit.
    pub fn finish(&mut self, timeout: Duration) -> Result<ExitStatus, String> {
        self.stdin.take();
        self.wait(timeout)
    }

    pub fn wait(&mut self, timeout: Duration) -> Result<ExitStatus, String> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().map_err(|e| e.to_string())? {
                return Ok(status);
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                return Err("agy did not exit in time".to_string());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn kill(&mut self) -> Result<ExitStatus, String> {
        self.signal(libc::SIGKILL);
        self.wait(Duration::from_secs(10))
    }

    pub fn stderr(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }

    /// Write every stdout line this process printed to `<name>.jsonl` in the
    /// directory `CAIRN_AGY_CONTRACT_RECORD` names, the raw material of a
    /// wire fixture. Nothing is written when it is unset.
    pub fn record(&self, name: &str) -> Outcome {
        let Some(dir) = std::env::var_os(RECORD_ENV) else {
            return Ok(());
        };
        let path = Path::new(&dir).join(format!("{name}.jsonl"));
        std::fs::create_dir_all(&dir)
            .and_then(|()| std::fs::write(&path, self.raw.join("\n") + "\n"))
            .map_err(|error| format!("recording {} failed: {error}", path.display()))
    }
}

/// Where [`Agy::record`] writes a case's raw stdout, when set.
const RECORD_ENV: &str = "CAIRN_AGY_CONTRACT_RECORD";

impl Drop for Agy {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
