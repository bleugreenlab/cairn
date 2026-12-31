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
use crate::codex::thread_progress::ThreadProgress;
use crate::interface::session::{InputError, InterruptCause, ServerReply};
use crate::wire::codex_app_server::errors::{
    active_turn_id_from_mismatch, is_no_active_turn_error,
};
use cairn_common::stack_sample::{PlatformSampler, StackSampler};

// WHY: Codex runs `git status` in a thread's folder. No agent can write that folder, and this keeps
// git from opening any repository even if one gets there.
pub const NO_GIT_DIR: &str = if cfg!(windows) { "NUL" } else { "/dev/null" };

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

const REQUEST_TIMED_OUT: &str = "codex app-server request timed out: ";

pub fn is_request_timeout(error: &str) -> bool {
    error.starts_with(REQUEST_TIMED_OUT)
}

type Reply = Result<Value, InputError>;

// WHY: Codex answers these before it hands a request to the thread. An internal error can follow
// input the thread already took.
const NOT_PROCESSED_ERROR_CODES: [i64; 4] = [-32600, -32601, -32602, -32001];

const LATE_ANSWER_WITHIN: Duration = Duration::from_secs(10);

type PendingMap = HashMap<u64, Sender<Reply>>;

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
    mcp_servers: Vec<String>,
    timeouts: RequestTimeouts,
    sampler: Arc<dyn StackSampler>,
    log_dir: Option<PathBuf>,
    interrupt_causes: Arc<Mutex<HashMap<String, InterruptCause>>>,
    server_version: Option<String>,
    thread_progress: ThreadProgress,
    write_failed: std::sync::atomic::AtomicBool,
}

impl AppServerClient {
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

    pub fn spawn_config(codex_path: &str, config_overrides: &[String], cwd: &str) -> SpawnConfig {
        let mut spawn_config = SpawnConfig::new(codex_path)
            .arg("app-server")
            .cwd(cwd)
            .env("GIT_DIR", NO_GIT_DIR)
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
                                        let _ = tx.send(Self::normalize_reply(msg));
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
            thread_progress: ThreadProgress::default(),
            write_failed: Default::default(),
        }
    }

    pub fn thread_progress(&self) -> &ThreadProgress {
        &self.thread_progress
    }

    pub fn with_server_version(mut self, version: Option<String>) -> Self {
        self.server_version = version;
        self
    }

    pub fn server_version(&self) -> Option<&str> {
        self.server_version.as_deref()
    }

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

    pub fn with_mcp_servers(mut self, names: Vec<String>) -> Self {
        self.mcp_servers = names;
        self
    }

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
        self.await_response(method, &rx)?
            .map(Self::result_of)
            .map_err(String::from)
    }

    pub fn send_input(&self, method: &str, params: Value) -> Reply {
        let thread_id = params["threadId"].clone();
        let (_, rx) = self.dispatch(method, params)?;
        match self.await_response(method, &rx) {
            Ok(reply) => reply,
            Err(error) => self
                .late_reply(&thread_id, &rx)
                .unwrap_or(Err(InputError::Unconfirmed(error))),
        }
        .map(Self::result_of)
    }

    // WHY: Codex runs one thread's requests in order, so once it answers a later one, the reply to
    // the input before it has been written.
    fn late_reply(&self, thread_id: &Value, rx: &Receiver<Reply>) -> Option<Reply> {
        let _ = self.send_request_within(
            "thread/goal/get",
            json!({ "threadId": thread_id }),
            std::time::Instant::now() + LATE_ANSWER_WITHIN,
        );
        rx.try_recv().ok()
    }

    pub fn send_request_within(
        &self,
        method: &str,
        params: Value,
        deadline: std::time::Instant,
    ) -> Result<Value, String> {
        let (id, rx) = self.dispatch(method, params)?;
        match rx.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now())) {
            Ok(response) => response.map(Self::result_of).map_err(String::from),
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

    pub fn request_deadline(&self) -> std::time::Instant {
        std::time::Instant::now() + self.timeouts.give_up
    }

    pub(crate) fn request_reply_until(
        &self,
        method: &str,
        params: Value,
        deadline: std::time::Instant,
        still_wanted: Option<&(dyn Fn() -> bool + Send)>,
    ) -> Result<Value, String> {
        let check = || {
            if still_wanted.is_some_and(|wanted| !wanted()) {
                Err(format!("Codex launch no longer wanted: {method}"))
            } else if std::time::Instant::now() >= deadline {
                Err(format!("{REQUEST_TIMED_OUT}{method}"))
            } else {
                Ok(())
            }
        };
        check()?;
        let (id, rx) = self.dispatch(method, params)?;
        let result = loop {
            if let Err(error) = check() {
                break Err(error);
            }
            let wait = deadline.saturating_duration_since(std::time::Instant::now());
            match rx.recv_timeout(wait.min(Duration::from_millis(250))) {
                Ok(result) => break check().and(result.map_err(String::from)),
                Err(RecvTimeoutError::Disconnected) => {
                    break Err(format!(
                        "codex app-server closed before answering: {method}"
                    ));
                }
                Err(RecvTimeoutError::Timeout) => {}
            }
        };
        if let Ok(mut pending) = self.pending.lock() {
            pending.remove(&id);
        }
        result
    }

    fn normalize_reply(message: Value) -> Reply {
        match message.get("error") {
            Some(error)
                if error["code"]
                    .as_i64()
                    .is_some_and(|code| NOT_PROCESSED_ERROR_CODES.contains(&code)) =>
            {
                Err(InputError::NotAccepted(error.to_string()))
            }
            Some(error) => Err(InputError::Unconfirmed(error.to_string())),
            None => Ok(message),
        }
    }

    fn result_of(message: Value) -> Value {
        message["result"].clone()
    }

    fn dispatch(&self, method: &str, params: Value) -> Result<(u64, Receiver<Reply>), InputError> {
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

    fn await_response(&self, method: &str, rx: &Receiver<Reply>) -> Result<Reply, String> {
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

    pub fn interrupt_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        cause: InterruptCause,
        deadline: Option<std::time::Instant>,
    ) -> Result<Value, String> {
        // WHY: recorded before the write, because the abort can arrive before the
        // server answers the request.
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
        .map_err(String::from)
    }

    pub fn respond(&self, id: &Value, result: Value) -> Result<(), String> {
        self.send_message(json!({
            "jsonrpc": "2.0",
            "id": id.clone(),
            "result": result,
        }))
        .map_err(String::from)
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
        .map_err(String::from)
    }

    pub fn reply(&self, id: &Value, reply: ServerReply) -> Result<(), String> {
        match reply {
            ServerReply::Result(result) => self.respond(id, result),
            ServerReply::Error { code, message } => self.respond_error(id, code, &message),
        }
    }

    pub fn shutdown(&self) {
        // WHY: a write blocked on a server that stopped reading holds the writer
        // lock until the child dies, so kill first and only try-lock the writer.
        if let Ok(mut child_guard) = self.child.lock() {
            if let Some(child) = child_guard.as_mut() {
                let _ = child.kill();
            }
        }
        if let Ok(mut writer) = self.writer.try_lock() {
            let _ = writer.take();
        }
    }

    // WHY: only a reaped process is known gone, so a false answer leaves the
    // caller to establish the exit some other way.
    pub fn shutdown_and_reap(&self, bound: Duration) -> bool {
        self.shutdown();
        let Ok(mut child_guard) = self.child.lock() else {
            return false;
        };
        child_guard.as_mut().is_some_and(|child| {
            cairn_platform::services::process::kill_and_reap(child.as_mut(), bound)
        })
    }

    // WHY: the app-server exits by itself on stdin EOF, so closing the pipe is its
    // graceful stop and no signal is sent.
    pub fn close_stdin(&self) {
        if let Ok(mut writer) = self.writer.lock() {
            let _ = writer.take();
        }
    }

    pub fn write_failed(&self) -> bool {
        self.write_failed.load(std::sync::atomic::Ordering::Acquire)
    }

    fn send_message(&self, msg: Value) -> Result<(), InputError> {
        let mut guard = self
            .writer
            .lock()
            .map_err(|e| format!("Poisoned lock: {}", e))?;
        // WHY: a failed write can leave half a line behind, and the next message would be read as
        // its end.
        if self.write_failed() {
            return Err(InputError::not_accepted(
                "an earlier write to Codex failed, so nothing more is written to it",
            ));
        }
        let writer = guard
            .as_mut()
            .ok_or_else(|| InputError::not_accepted("Codex stdin unavailable"))?;
        let line =
            serde_json::to_string(&msg).map_err(|e| InputError::NotAccepted(e.to_string()))?;
        writeln!(writer, "{}", line).map_err(|e| {
            self.write_failed
                .store(true, std::sync::atomic::Ordering::Release);
            InputError::Unconfirmed(e.to_string())
        })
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
        if request.get("method").is_none() {
            return Ok(());
        }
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
        let response = (self.respond)(&request)
            .map_err(InputError::Unconfirmed)
            .and_then(AppServerClient::normalize_reply);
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
            assert!(config.env.contains_key("GIT_DIR"));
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

    struct SlowThread {
        pending: Arc<Mutex<PendingMap>>,
        held: Option<u64>,
        answers_late: bool,
        written: Arc<Mutex<Vec<String>>>,
    }

    impl Write for SlowThread {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let Ok(request) = serde_json::from_slice::<Value>(buf) else {
                return Ok(buf.len());
            };
            let id = request["id"].as_u64().unwrap();
            let method = request["method"].as_str().unwrap().to_string();
            self.written.lock().unwrap().push(method.clone());
            if method == "turn/start" {
                self.held = Some(id);
                return Ok(buf.len());
            }
            let answer = |id: u64| {
                let reply = Ok(json!({"id": id, "result": {"turn": {"id": "late"}}}));
                let waiter = self.pending.lock().unwrap().remove(&id);
                let _ = waiter.unwrap().send(reply);
            };
            if let (true, Some(held)) = (self.answers_late, self.held) {
                answer(held);
            }
            answer(id);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_slow_reply_is_taken_once_the_thread_answers_a_later_request() {
        for answers_late in [true, false] {
            let pending: Arc<Mutex<PendingMap>> = Default::default();
            let written: Arc<Mutex<Vec<String>>> = Default::default();
            let writer = std::io::LineWriter::new(SlowThread {
                pending: pending.clone(),
                held: None,
                answers_late,
                written: written.clone(),
            });
            let client = AppServerClient::new(None, Box::new(writer), pending, unbounded().1, None)
                .with_stack_sampling(
                    FakeSampler::new(Duration::ZERO, Err("no sample".into())),
                    Duration::from_millis(1),
                    Duration::from_millis(5),
                    None,
                );
            let reply = client.send_input("turn/start", json!({"threadId": "t"}));
            match reply {
                Ok(value) => {
                    assert!(answers_late);
                    assert_eq!(value["turn"]["id"], "late");
                }
                Err(error) => {
                    assert!(!answers_late, "{error}");
                    assert!(matches!(error, InputError::Unconfirmed(_)));
                }
            }
            assert_eq!(*written.lock().unwrap(), ["turn/start", "thread/goal/get"]);
        }
    }

    #[test]
    fn nothing_is_written_after_a_failed_write() {
        struct FailsOnce(Arc<Mutex<usize>>);
        impl Write for FailsOnce {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                *self.0.lock().unwrap() += 1;
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let writes = Arc::new(Mutex::new(0));
        let client = AppServerClient::new(
            None,
            Box::new(FailsOnce(writes.clone())),
            Default::default(),
            unbounded().1,
            None,
        );
        assert!(matches!(
            client.send_message(json!({})),
            Err(InputError::Unconfirmed(_))
        ));
        assert!(matches!(
            client.send_message(json!({})),
            Err(InputError::NotAccepted(_))
        ));
        assert_eq!(*writes.lock().unwrap(), 1);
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
