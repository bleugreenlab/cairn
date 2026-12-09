use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use crossbeam_channel::{bounded, unbounded, Receiver, RecvTimeoutError, Sender};
use serde_json::{json, Value};

use cairn_platform::services::process::{ChildProcess, ProcessSpawner, SpawnConfig};

use crate::codex::stack_sample::{PendingSample, SAMPLE_AFTER};
use crate::interface::session::{InterruptCause, ServerReply};
use crate::wire::codex_app_server::errors::{
    active_turn_id_from_mismatch, is_no_active_turn_error,
};
use cairn_common::stack_sample::{PlatformSampler, StackSampler};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// How a request the server never answered within its bound opens its error,
/// whatever stack sample follows.
const REQUEST_TIMED_OUT: &str = "codex app-server request timed out: ";

/// Whether `error`, as a request returned it, is one the server never
/// answered within the request's bound (as opposed to one it refused, or a
/// server that closed).
pub fn is_request_timeout(error: &str) -> bool {
    error.starts_with(REQUEST_TIMED_OUT)
}

type PendingMap = HashMap<u64, Sender<Result<Value, String>>>;

/// When a pending request's server is sampled, and when the request is
/// given up on.
#[derive(Debug, Clone, Copy)]
struct RequestTimeouts {
    sample_after: Duration,
    give_up: Duration,
}

const REQUEST_TIMEOUTS: RequestTimeouts = RequestTimeouts {
    sample_after: SAMPLE_AFTER,
    give_up: REQUEST_TIMEOUT,
};

pub struct AppServerClient {
    child: Arc<Mutex<Option<Box<dyn ChildProcess>>>>,
    writer: Arc<Mutex<Option<Box<dyn Write + Send>>>>,
    next_id: Arc<Mutex<u64>>,
    pending: Arc<Mutex<PendingMap>>,
    notification_rx: Receiver<Value>,
    /// The MCP servers this process was started with, by name, so a thread
    /// opened tool-free can switch each of them off for itself.
    mcp_servers: Vec<String>,
    timeouts: RequestTimeouts,
    /// Samples the process's stacks when a request hangs
    /// (see [`crate::codex::stack_sample`]).
    sampler: Arc<dyn StackSampler>,
    /// `$CODEX_HOME/log`, where a sample's full report is written.
    log_dir: Option<PathBuf>,
    /// Why each turn this server was asked to interrupt was interrupted, by
    /// provider turn id, until that turn's terminal notification takes it.
    interrupt_causes: Arc<Mutex<HashMap<String, InterruptCause>>>,
    /// The release this process reported in its `initialize` answer, when it
    /// was read.
    server_version: Option<String>,
}

impl AppServerClient {
    /// Spawn `codex app-server`. Each of `config_overrides` is passed as one
    /// `-c <key=value>`; this is how a process receives its MCP servers.
    pub fn spawn(
        process: &dyn ProcessSpawner,
        codex_path: &str,
        config_overrides: &[String],
        env: &HashMap<String, String>,
        cwd: &str,
    ) -> Result<Self, String> {
        let mut spawn_config = Self::spawn_config(codex_path, config_overrides, cwd);
        for (k, v) in env {
            spawn_config = spawn_config.env(k, v);
        }
        Self::launch(|config| process.spawn(config), spawn_config)
    }

    /// `codex app-server` in `cwd`, each of `config_overrides` passed as one
    /// `-c <key=value>`. The caller adds the environment.
    pub fn spawn_config(codex_path: &str, config_overrides: &[String], cwd: &str) -> SpawnConfig {
        let mut spawn_config = SpawnConfig::new(codex_path)
            .arg("app-server")
            .cwd(cwd)
            .stdin(true);
        for (key, value) in crate::session::codex::home::project_config_overrides(cwd) {
            let value = toml::Value::try_from(value).expect("project trust is TOML");
            spawn_config = spawn_config.arg("-c").arg(&format!("{key}={value}"));
        }
        for value in config_overrides {
            spawn_config = spawn_config.arg("-c").arg(value);
        }
        spawn_config
    }

    /// Start the app-server `config` describes with `spawn`, and connect to it.
    pub fn launch(
        spawn: impl FnOnce(SpawnConfig) -> Result<Box<dyn ChildProcess>, String>,
        config: SpawnConfig,
    ) -> Result<Self, String> {
        let log_dir = config
            .env
            .get("CODEX_HOME")
            .map(|home| PathBuf::from(home).join("log"));
        let mut child = spawn(config)?;
        let stdout = child
            .take_stdout()
            .ok_or_else(|| "Failed to capture Codex stdout".to_string())?;
        let stderr = child.take_stderr();
        let stdin = child
            .take_stdin()
            .ok_or_else(|| "Failed to capture Codex stdin".to_string())?;

        if let Some(stderr) = stderr {
            thread::spawn(move || {
                for line in stderr.lines().map_while(Result::ok) {
                    log::debug!("codex app-server stderr: {}", line);
                }
            });
        }

        let (notif_tx, notif_rx) = unbounded();
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let pending_clone = pending.clone();

        thread::spawn(move || {
            for line in stdout.lines() {
                match line {
                    Ok(line) if !line.trim().is_empty() => {
                        match serde_json::from_str::<Value>(&line) {
                            Ok(msg) => {
                                if let Some(id) = msg.get("id").and_then(|v| v.as_u64()) {
                                    let has_method = msg.get("method").is_some();
                                    let is_response =
                                        msg.get("result").is_some() || msg.get("error").is_some();
                                    if has_method && !is_response {
                                        let _ = notif_tx.send(msg);
                                    } else if let Some(tx) = pending_clone
                                        .lock()
                                        .ok()
                                        .and_then(|mut map| map.remove(&id))
                                    {
                                        let outcome = if msg.get("error").is_some() {
                                            Err(msg["error"].clone().to_string())
                                        } else {
                                            Ok(msg)
                                        };
                                        let _ = tx.send(outcome);
                                    } else {
                                        log::warn!(
                                            "codex app-server: response {} had no pending waiter",
                                            id
                                        );
                                    }
                                } else {
                                    let _ = notif_tx.send(msg);
                                }
                            }
                            Err(e) => {
                                log::warn!("codex app-server: invalid JSON ({}): {}", e, line);
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        log::error!("codex app-server read error: {}", e);
                        break;
                    }
                }
            }
        });

        Ok(Self::new(Some(child), stdin, pending, notif_rx, log_dir))
    }

    fn new(
        child: Option<Box<dyn ChildProcess>>,
        writer: Box<dyn Write + Send>,
        pending: Arc<Mutex<PendingMap>>,
        notification_rx: Receiver<Value>,
        log_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            child: Arc::new(Mutex::new(child)),
            writer: Arc::new(Mutex::new(Some(writer))),
            next_id: Arc::new(Mutex::new(1)),
            pending,
            notification_rx,
            mcp_servers: Vec::new(),
            timeouts: REQUEST_TIMEOUTS,
            sampler: Arc::new(PlatformSampler),
            log_dir,
            interrupt_causes: Arc::new(Mutex::new(HashMap::new())),
            server_version: None,
        }
    }

    /// Record the release the process reported when it was initialized.
    pub fn with_server_version(mut self, version: Option<String>) -> Self {
        self.server_version = version;
        self
    }

    /// The release this process runs, as its `initialize` answer reported
    /// it; not necessarily the one installed now, which an update may have
    /// replaced since the process started.
    pub fn server_version(&self) -> Option<&str> {
        self.server_version.as_deref()
    }

    /// Sample with `sampler` after `sample_after`, give up after `give_up`,
    /// and write full samples into `log_dir`.
    #[cfg(test)]
    fn with_stack_sampling(
        mut self,
        sampler: Arc<dyn StackSampler>,
        sample_after: Duration,
        give_up: Duration,
        log_dir: Option<PathBuf>,
    ) -> Self {
        self.sampler = sampler;
        self.timeouts = RequestTimeouts {
            sample_after,
            give_up,
        };
        self.log_dir = log_dir;
        self
    }

    /// Record the names of the MCP servers this process was started with.
    pub fn with_mcp_servers(mut self, names: Vec<String>) -> Self {
        self.mcp_servers = names;
        self
    }

    /// The MCP servers this process was started with, by name.
    pub fn mcp_servers(&self) -> &[String] {
        &self.mcp_servers
    }

    pub fn notifications(&self) -> Receiver<Value> {
        self.notification_rx.clone()
    }

    pub fn child_handle(&self) -> Arc<Mutex<Option<Box<dyn ChildProcess>>>> {
        self.child.clone()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test_scripted(
        responses: Vec<Result<Value, String>>,
        requests: Arc<Mutex<Vec<Value>>>,
    ) -> Self {
        let mut responses = std::collections::VecDeque::from(responses);
        Self::for_test_responding(
            move |request| {
                responses.pop_front().unwrap_or_else(|| {
                    Err(format!(
                        "scripted app-server response missing for {}",
                        request["method"]
                    ))
                })
            },
            requests,
        )
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test_responding(
        respond: impl FnMut(&Value) -> Result<Value, String> + Send + 'static,
        requests: Arc<Mutex<Vec<Value>>>,
    ) -> Self {
        Self::for_test_with_notifications(respond, requests).0
    }

    /// A scripted client whose notification stream the test writes to. The
    /// stream stays open while the returned sender lives.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test_with_notifications(
        respond: impl FnMut(&Value) -> Result<Value, String> + Send + 'static,
        requests: Arc<Mutex<Vec<Value>>>,
    ) -> (Self, Sender<Value>) {
        let (notif_tx, notif_rx) = unbounded();
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let writer = ScriptedAppServerWriter {
            pending: pending.clone(),
            respond: Box::new(respond),
            requests,
            buffer: Vec::new(),
        };

        let client = Self::new(None, Box::new(writer), pending, notif_rx, None);
        (client, notif_tx)
    }

    /// A client whose server records every request and never answers one:
    /// a hung server, with its pipe still open.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test_silent(requests: Arc<Mutex<Vec<Value>>>) -> Self {
        let (_notifications, notif_rx) = unbounded();
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let writer = SilentAppServerWriter {
            requests,
            buffer: Vec::new(),
        };
        Self::new(None, Box::new(writer), pending, notif_rx, None)
    }

    /// A client whose every write blocks until `gate`'s sender is dropped,
    /// then fails: a server that has stopped reading its stdin.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test_unread(gate: Receiver<()>) -> Self {
        let (_notifications, notif_rx) = unbounded();
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        Self::new(
            None,
            Box::new(UnreadAppServerWriter { gate }),
            pending,
            notif_rx,
            None,
        )
    }

    pub fn send_request(&self, method: &str, params: Value) -> Result<Value, String> {
        let (_, rx) = self.dispatch(method, params)?;
        self.await_response(method, &rx)?.and_then(Self::result_of)
    }

    /// [`Self::send_request`], given up at `deadline` rather than after the
    /// full request timeout: for cleanup that must finish on a server that
    /// has stopped answering.
    pub fn send_request_within(
        &self,
        method: &str,
        params: Value,
        deadline: std::time::Instant,
    ) -> Result<Value, String> {
        let (id, rx) = self.dispatch(method, params)?;
        match rx.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now())) {
            Ok(response) => response.and_then(Self::result_of),
            Err(_) => {
                if let Ok(mut pending) = self.pending.lock() {
                    pending.remove(&id);
                }
                Err(format!(
                    "codex app-server request {method} gave no answer before its deadline"
                ))
            }
        }
    }

    fn result_of(message: Value) -> Result<Value, String> {
        match message.get("error") {
            Some(error) => Err(error.to_string()),
            None => Ok(message["result"].clone()),
        }
    }

    /// Send `method` and answer the request's id and the channel its
    /// response arrives on.
    fn dispatch(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(u64, Receiver<Result<Value, String>>), String> {
        let id = {
            let mut guard = self
                .next_id
                .lock()
                .map_err(|e| format!("Poisoned lock: {}", e))?;
            let current = *guard;
            *guard += 1;
            current
        };

        let (tx, rx) = bounded(1);
        self.pending
            .lock()
            .map_err(|e| format!("Poisoned lock: {}", e))?
            .insert(id, tx);

        self.send_message(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))?;
        Ok((id, rx))
    }

    /// Wait for `method`'s response. Past `sample_after` the server's stacks
    /// are sampled on another thread, and the error a request that then times
    /// out returns carries what the sample has found by then.
    fn await_response(
        &self,
        method: &str,
        rx: &Receiver<Result<Value, String>>,
    ) -> Result<Result<Value, String>, String> {
        let timed_out = || format!("{REQUEST_TIMED_OUT}{method}");
        let RequestTimeouts {
            sample_after,
            give_up,
        } = self.timeouts;
        match rx.recv_timeout(sample_after) {
            Ok(response) => return Ok(response),
            Err(RecvTimeoutError::Disconnected) => {
                return Err(format!(
                    "codex app-server closed before answering: {method}"
                ))
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
        let pid = self
            .child
            .lock()
            .ok()
            .and_then(|child| child.as_ref().map(|child| child.id()));
        let sample = PendingSample::start(
            self.sampler.clone(),
            pid,
            self.log_dir.as_deref(),
            method,
            sample_after,
        );
        rx.recv_timeout(give_up.saturating_sub(sample_after))
            .map_err(|_| format!("{}\n{}", timed_out(), sample.report()))
    }

    /// Ask the server to stop `turn_id` on `thread_id` because of `cause`, and
    /// keep the cause until that turn's terminal notification takes it
    /// ([`Self::take_interrupt_cause`]). Every `turn/interrupt` Cairn sends
    /// goes through here, so every abort Cairn caused can say why.
    ///
    /// The cause is recorded before the request is written, because the abort
    /// can arrive before the answer does. The first cause recorded for a turn
    /// stands: a later interrupt of the same turn (a pooled release after a
    /// teardown) echoes it. A request refused because that turn is not the
    /// active one takes its cause back; any other failure leaves it, since the
    /// interrupt may still have been delivered. `deadline` bounds the wait for
    /// the answer; `None` waits the client's full request timeout.
    pub fn interrupt_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        cause: InterruptCause,
        deadline: Option<std::time::Instant>,
    ) -> Result<Value, String> {
        let recorded = match self.interrupt_causes.lock() {
            Ok(mut causes) if !causes.contains_key(turn_id) => {
                causes.insert(turn_id.to_string(), cause);
                true
            }
            _ => false,
        };
        let params = json!({ "threadId": thread_id, "turnId": turn_id });
        let result = match deadline {
            Some(deadline) => self.send_request_within("turn/interrupt", params, deadline),
            None => self.send_request("turn/interrupt", params),
        };
        if let Err(error) = &result {
            if recorded
                && (is_no_active_turn_error(error) || active_turn_id_from_mismatch(error).is_some())
            {
                self.take_interrupt_cause(turn_id);
            }
        }
        result
    }

    /// Why Cairn interrupted `turn_id`, removing the record: `None` when it
    /// never asked. A reader calls this on each terminal notification, so a
    /// record lives exactly as long as the turn it names.
    pub fn take_interrupt_cause(&self, turn_id: &str) -> Option<InterruptCause> {
        self.interrupt_causes
            .lock()
            .ok()
            .and_then(|mut causes| causes.remove(turn_id))
    }

    pub fn send_notification(&self, method: &str, params: Value) -> Result<(), String> {
        self.send_message(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
    }

    pub fn respond(&self, id: &Value, result: Value) -> Result<(), String> {
        self.send_message(json!({
            "jsonrpc": "2.0",
            "id": id.clone(),
            "result": result,
        }))
    }

    pub fn respond_error(&self, id: &Value, code: i32, message: &str) -> Result<(), String> {
        self.send_message(json!({
            "jsonrpc": "2.0",
            "id": id.clone(),
            "error": {
                "code": code,
                "message": message,
            }
        }))
    }

    /// Answer the server request `id` with `reply`.
    pub fn reply(&self, id: &Value, reply: ServerReply) -> Result<(), String> {
        match reply {
            ServerReply::Result(result) => self.respond(id, result),
            ServerReply::Error { code, message } => self.respond_error(id, code, &message),
        }
    }

    /// Force the app-server transport closed.
    ///
    /// Normal user Stop uses `turn/interrupt`, which hard-aborts the active turn
    /// while preserving the app-server for a warm follow-up. Reserve shutdown for
    /// hard teardown paths such as crashes, watchdog expiry, and session eviction.
    ///
    /// Never waits on the writer: a write blocked on a server that has stopped
    /// reading holds the writer lock, and only the child's death releases it.
    /// So the child is killed first, and the writer is dropped only if no
    /// write holds it; a write still in flight then fails on the dead pipe.
    pub fn shutdown(&self) {
        if let Ok(mut child_guard) = self.child.lock() {
            if let Some(child) = child_guard.as_mut() {
                let _ = child.kill();
            }
        }
        if let Ok(mut writer) = self.writer.try_lock() {
            let _ = writer.take();
        }
    }

    /// [`Self::shutdown`], then wait at most `bound` for the killed server to
    /// be reaped. Answers whether it was: only then is the process provably
    /// gone, so nothing else can start on what it held.
    pub fn shutdown_and_reap(&self, bound: Duration) -> bool {
        self.shutdown();
        let Ok(mut child_guard) = self.child.lock() else {
            return false;
        };
        child_guard.as_mut().is_some_and(|child| {
            cairn_platform::services::process::kill_and_reap(child.as_mut(), bound)
        })
    }

    /// Close the server's stdin and signal nothing: a server exits on EOF by
    /// itself, as it does when the runner holding its pipe dies. Every later
    /// request fails with stdin unavailable.
    pub fn close_stdin(&self) {
        if let Ok(mut writer) = self.writer.lock() {
            let _ = writer.take();
        }
    }

    fn send_message(&self, msg: Value) -> Result<(), String> {
        let mut guard = self
            .writer
            .lock()
            .map_err(|e| format!("Poisoned lock: {}", e))?;
        let writer = guard
            .as_mut()
            .ok_or_else(|| "Codex stdin unavailable".to_string())?;
        let line = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
        writeln!(writer, "{}", line).map_err(|e| e.to_string())
    }
}

#[cfg(any(test, feature = "test-utils"))]
type ScriptedResponse = Box<dyn FnMut(&Value) -> Result<Value, String> + Send>;

#[cfg(any(test, feature = "test-utils"))]
struct ScriptedAppServerWriter {
    pending: Arc<Mutex<PendingMap>>,
    respond: ScriptedResponse,
    requests: Arc<Mutex<Vec<Value>>>,
    buffer: Vec<u8>,
}

#[cfg(any(test, feature = "test-utils"))]
impl ScriptedAppServerWriter {
    fn process_line(&mut self, line: &[u8]) -> std::io::Result<()> {
        let request: Value = serde_json::from_slice(line).map_err(std::io::Error::other)?;
        self.requests.lock().unwrap().push(request.clone());
        let id = request
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| std::io::Error::other("scripted request missing id"))?;
        let tx = self
            .pending
            .lock()
            .unwrap()
            .remove(&id)
            .ok_or_else(|| std::io::Error::other("scripted request had no pending waiter"))?;
        let response = (self.respond)(&request);
        let _ = tx.send(response);
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Write for ScriptedAppServerWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buffer.extend_from_slice(buf);
        while let Some(newline) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let mut line: Vec<u8> = self.buffer.drain(..=newline).collect();
            if line.ends_with(b"\n") {
                line.pop();
            }
            if line.ends_with(b"\r") {
                line.pop();
            }
            if !line.is_empty() {
                self.process_line(&line)?;
            }
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
struct UnreadAppServerWriter {
    gate: Receiver<()>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Write for UnreadAppServerWriter {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        let _ = self.gate.recv();
        Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "the test server's stdin was never read",
        ))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
struct SilentAppServerWriter {
    requests: Arc<Mutex<Vec<Value>>>,
    buffer: Vec<u8>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Write for SilentAppServerWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buffer.extend_from_slice(buf);
        while let Some(newline) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.buffer.drain(..=newline).collect();
            if let Ok(request) = serde_json::from_slice::<Value>(&line) {
                self.requests.lock().unwrap().push(request);
            }
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_platform::services::process::{MockChildProcess, MockProcessSpawner};

    #[test]
    fn spawn_uses_requested_working_directory() {
        let mut process = MockProcessSpawner::new();
        process.expect_spawn().return_once(|config| {
            assert_eq!(config.program, "codex");
            let args = &config.args;
            assert_eq!(args[0], "app-server");
            assert_eq!(args[1], "-c");
            let (key, value) = args[2].split_once('=').unwrap();
            assert_eq!(key, "projects");
            let projects: toml::Value = format!("projects={value}").parse().unwrap();
            for path in ["/tmp/worktree", "/tmp", "/"] {
                assert_eq!(
                    projects["projects"][path]["trust_level"].as_str(),
                    Some("untrusted"),
                    "project {path} must be untrusted"
                );
            }
            assert_eq!(&args[3..], &["-c", "mcp_servers.cairn={url=\"u\"}"]);
            assert_eq!(config.cwd.as_deref(), Some("/tmp/worktree"));
            Ok(Box::new(MockChildProcess::with_stdout(42, vec![])))
        });

        let client = AppServerClient::spawn(
            &process,
            "codex",
            &["mcp_servers.cairn={url=\"u\"}".to_string()],
            &HashMap::new(),
            "/tmp/worktree",
        )
        .expect("app-server should spawn");
        drop(client);
    }

    /// Every line written to the app-server's stdin.
    struct Written(Arc<Mutex<Vec<u8>>>);

    impl Write for Written {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_reply_is_sent_as_a_json_rpc_result_or_error() {
        let written = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::new(
            None,
            Box::new(Written(written.clone())),
            Arc::new(Mutex::new(HashMap::new())),
            unbounded().1,
            None,
        );

        client
            .reply(&json!(42), ServerReply::Result(json!({"ok": true})))
            .unwrap();
        client
            .reply(
                &json!("req-7"),
                ServerReply::Error {
                    code: -32000,
                    message: "refused".to_string(),
                },
            )
            .unwrap();

        let written = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        let lines: Vec<Value> = written
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            lines,
            vec![
                json!({"jsonrpc": "2.0", "id": 42, "result": {"ok": true}}),
                json!({"jsonrpc": "2.0", "id": "req-7",
                    "error": {"code": -32000, "message": "refused"}}),
            ]
        );
    }

    /// A sampler that answers `outcome` after `delay`, recording each pid.
    struct FakeSampler {
        pids: Mutex<Vec<u32>>,
        delay: Duration,
        outcome: Result<String, String>,
    }

    impl FakeSampler {
        fn new(delay: Duration, outcome: Result<String, String>) -> Arc<Self> {
            Arc::new(Self {
                pids: Mutex::new(Vec::new()),
                delay,
                outcome,
            })
        }
    }

    impl StackSampler for FakeSampler {
        fn sample(&self, pid: u32, _seconds: u32, _limit: Duration) -> Result<String, String> {
            self.pids.lock().unwrap().push(pid);
            thread::sleep(self.delay);
            self.outcome.clone()
        }
    }

    const SAMPLE_AFTER: Duration = Duration::from_millis(50);
    const GIVE_UP: Duration = Duration::from_millis(600);

    /// A server (pid 42) that reads every request and answers none.
    fn silent_server(sampler: Arc<FakeSampler>, log_dir: Option<PathBuf>) -> AppServerClient {
        AppServerClient::launch(
            |_| Ok(Box::new(MockChildProcess::with_stdout(42, vec![]))),
            SpawnConfig::new("codex"),
        )
        .unwrap()
        .with_stack_sampling(sampler, SAMPLE_AFTER, GIVE_UP, log_dir)
    }

    fn timed_request(client: &AppServerClient) -> (String, Duration) {
        let started = std::time::Instant::now();
        let error = client
            .send_request("thread/start", json!({}))
            .expect_err("nothing answers");
        (error, started.elapsed())
    }

    #[test]
    fn a_request_pending_past_the_threshold_is_sampled_once_and_its_timeout_carries_the_excerpt() {
        let logs = tempfile::tempdir().unwrap();
        let report = format!(
            "Call graph:\n  parked in thread_start\n{}",
            "frame\n".repeat(2000)
        );
        let sampler = FakeSampler::new(Duration::ZERO, Ok(report.clone()));
        let client = silent_server(sampler.clone(), Some(logs.path().join("log")));

        let (error, elapsed) = timed_request(&client);

        assert_eq!(*sampler.pids.lock().unwrap(), [42]);
        assert!(
            error.starts_with("codex app-server request timed out: thread/start\nstack sample of pid 42 (full output: "),
            "{error}"
        );
        assert!(error.contains("parked in thread_start"), "{error}");
        assert!(
            error.len() < crate::codex::stack_sample::EXCERPT_BYTES + 512,
            "the excerpt is capped: {} bytes",
            error.len()
        );
        assert!(elapsed >= GIVE_UP, "{elapsed:?}");
        let saved: Vec<_> = std::fs::read_dir(logs.path().join("log"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(saved.len(), 1);
        assert!(saved[0]
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("app-server-stack-42-"));
        assert_eq!(std::fs::read_to_string(&saved[0]).unwrap(), report);
    }

    #[test]
    fn a_sampler_that_fails_or_hangs_leaves_the_timeout_as_it_was() {
        let failing = FakeSampler::new(Duration::ZERO, Err("sample is not installed".to_string()));
        let (error, elapsed) = timed_request(&silent_server(failing.clone(), None));
        assert_eq!(
            error,
            "codex app-server request timed out: thread/start\nno stack sample was taken of pid 42: sample is not installed"
        );
        assert!(elapsed >= GIVE_UP, "{elapsed:?}");

        // Far longer than the request waits: a timeout that waited on the
        // sample would take all of it.
        let hanging = FakeSampler::new(Duration::from_secs(10), Ok("late".to_string()));
        let logs = tempfile::tempdir().unwrap();
        let (error, elapsed) =
            timed_request(&silent_server(hanging.clone(), Some(logs.path().into())));
        assert!(
            elapsed >= GIVE_UP && elapsed < Duration::from_secs(3),
            "the timeout does not wait on the sample: {elapsed:?}"
        );
        assert!(
            error.starts_with(
                "codex app-server request timed out: thread/start\nthe stack sample of pid 42 was still running; it will be written to "
            ),
            "{error}"
        );
        assert_eq!(*hanging.pids.lock().unwrap(), [42]);
    }

    #[test]
    fn a_request_answered_before_the_threshold_is_not_sampled() {
        let sampler = FakeSampler::new(Duration::ZERO, Ok("unused".to_string()));
        let client = AppServerClient::for_test_responding(
            |_| Ok(json!({"result": {"ok": true}})),
            Arc::new(Mutex::new(Vec::new())),
        )
        .with_stack_sampling(sampler.clone(), SAMPLE_AFTER, GIVE_UP, None);

        let result = client.send_request("thread/start", json!({})).unwrap();

        assert_eq!(result, json!({"ok": true}));
        assert!(sampler.pids.lock().unwrap().is_empty());
    }

    #[test]
    fn a_server_launched_in_a_codex_home_writes_its_samples_under_its_log_directory() {
        let client = AppServerClient::launch(
            |_| Ok(Box::new(MockChildProcess::with_stdout(42, vec![]))),
            SpawnConfig::new("codex").env("CODEX_HOME", "/homes/codex"),
        )
        .unwrap();
        assert_eq!(client.log_dir, Some(PathBuf::from("/homes/codex/log")));
    }

    /// cairn/8733: only a request the server never answered reads as a
    /// timeout, whatever stack sample follows; a server that closed does not.
    #[test]
    fn only_an_unanswered_request_reads_as_a_timeout() {
        assert!(is_request_timeout(
            "codex app-server request timed out: thread/start\nno stack sample was taken of pid 42"
        ));
        assert!(!is_request_timeout(
            "codex app-server closed before answering: thread/start"
        ));
        assert!(!is_request_timeout("thread not found"));
    }
}
