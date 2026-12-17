//! JSON-RPC 2.0 stdio client for one `agy acp` process.
//!
//! Follows the `cairn-models/src/codex/app_server.rs` threading pattern: a
//! mutex-protected stdin writer, a stdout reader thread that routes responses,
//! server-to-client permission requests, and `session/update` notifications,
//! and a rolling stderr tail thread for diagnostics and EOF refusal checks.

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use crossbeam_channel::{bounded, Receiver, RecvTimeoutError, Sender};
use serde_json::{json, Value};

use crate::interface::session::InterruptCause;
use crate::session::agy::events::AgyEventMapper;
use crate::session::events::SessionEvent;
use crate::wire::agy_acp::{
    evaluate_permission, jsonrpc_notification, jsonrpc_request, method_not_found_response,
    parse_incoming_message, parse_permission_request, parse_prompt_result, parse_session_update,
    permission_response, IncomingMessage, JsonRpcError, PermissionDecision,
};

const STDERR_TAIL_LIMIT: usize = 40;
const STDERR_EOF_SETTLE: Duration = Duration::from_millis(50);

/// Shared turn lifecycle state coordinated between [`AcpClient`]'s reader
/// thread and [`super::AgyControl`].
#[derive(Debug, Default)]
pub(crate) struct TurnState {
    pub in_flight: bool,
    pub active_prompt_id: Option<u64>,
    pub interrupt_cause: Option<InterruptCause>,
    pub retired: Option<String>,
    pub session_id: Option<String>,
    // Audit history includes warm-up requests; only an active real turn owns a failure.
    pub denied_permission: Option<String>,
}

/// One `session/request_permission` observed by [`AcpClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedPermission {
    pub tool_name: Option<String>,
    pub allowed: bool,
}

/// Failure from a synchronous [`AcpClient::request`] call.
#[derive(Debug)]
pub(crate) enum AcpRpcError {
    Rpc(JsonRpcError),
    Write(String),
    Timeout(String),
    Closed(String),
}

impl std::fmt::Display for AcpRpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rpc(err) => write!(f, "{err}"),
            Self::Write(msg) | Self::Timeout(msg) | Self::Closed(msg) => f.write_str(msg),
        }
    }
}

type PendingMap = HashMap<u64, Sender<Result<Value, JsonRpcError>>>;

pub(crate) struct AcpClient {
    writer: Arc<Mutex<Option<Box<dyn Write + Send>>>>,
    next_id: AtomicU64,
    pending: Arc<Mutex<PendingMap>>,
    in_warmup: Arc<AtomicBool>,
    stderr_tail: Arc<Mutex<Vec<String>>>,
    turn_state: Arc<Mutex<TurnState>>,
    turn_settle_cv: Arc<Condvar>,
    permissions: Arc<Mutex<Vec<RecordedPermission>>>,
}

impl AcpClient {
    pub(crate) fn start(
        stdin: Box<dyn Write + Send>,
        stdout: Box<dyn BufRead + Send>,
        stderr: Option<Box<dyn BufRead + Send>>,
        allowed_servers: Vec<String>,
        event_tx: Sender<SessionEvent>,
        turn_state: Arc<Mutex<TurnState>>,
        turn_settle_cv: Arc<Condvar>,
    ) -> Arc<Self> {
        let writer = Arc::new(Mutex::new(Some(stdin)));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let in_warmup = Arc::new(AtomicBool::new(false));
        let stderr_tail = Arc::new(Mutex::new(Vec::new()));
        let permissions = Arc::new(Mutex::new(Vec::new()));

        if let Some(mut stderr_reader) = stderr {
            let tail = Arc::clone(&stderr_tail);
            thread::Builder::new()
                .name("agy-acp-stderr".to_string())
                .spawn(move || {
                    let mut line = String::new();
                    loop {
                        line.clear();
                        match stderr_reader.read_line(&mut line) {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                let trimmed = line.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                let mut buf = tail.lock().unwrap_or_else(|e| e.into_inner());
                                if buf.len() >= STDERR_TAIL_LIMIT {
                                    buf.remove(0);
                                }
                                buf.push(trimmed.to_string());
                            }
                        }
                    }
                })
                .ok();
        }

        let client = Arc::new(Self {
            writer: Arc::clone(&writer),
            next_id: AtomicU64::new(1),
            pending: Arc::clone(&pending),
            in_warmup: Arc::clone(&in_warmup),
            stderr_tail: Arc::clone(&stderr_tail),
            turn_state: Arc::clone(&turn_state),
            turn_settle_cv: Arc::clone(&turn_settle_cv),
            permissions: Arc::clone(&permissions),
        });

        let reader_writer = Arc::clone(&writer);
        let reader_pending = Arc::clone(&pending);
        let reader_warmup = Arc::clone(&in_warmup);
        let reader_stderr = Arc::clone(&stderr_tail);
        let reader_turn_state = Arc::clone(&turn_state);
        let reader_cv = Arc::clone(&turn_settle_cv);
        let reader_perms = Arc::clone(&permissions);

        thread::Builder::new()
            .name("agy-acp-stdout".to_string())
            .spawn(move || {
                run_stdout_loop(
                    stdout,
                    reader_writer,
                    reader_pending,
                    reader_warmup,
                    reader_stderr,
                    reader_turn_state,
                    reader_cv,
                    reader_perms,
                    allowed_servers,
                    event_tx,
                );
            })
            .expect("spawn agy-acp-stdout reader thread");

        client
    }

    pub(crate) fn set_in_warmup(&self, value: bool) {
        self.in_warmup.store(value, Ordering::Release);
    }

    pub(crate) fn stderr_tail(&self) -> Arc<Mutex<Vec<String>>> {
        Arc::clone(&self.stderr_tail)
    }

    pub(crate) fn stderr_text(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|lines| lines.join("\n"))
            .unwrap_or_default()
    }

    pub(crate) fn recorded_permissions(&self) -> Vec<RecordedPermission> {
        self.permissions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn write_frame(&self, frame: &Value) -> Result<(), String> {
        let mut line = serde_json::to_string(frame)
            .map_err(|error| format!("Failed to serialize ACP frame: {error}"))?;
        line.push('\n');
        let mut guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let Some(stdin) = guard.as_mut() else {
            return Err("Antigravity stdin is closed".to_string());
        };
        stdin
            .write_all(line.as_bytes())
            .and_then(|()| stdin.flush())
            .map_err(|error| format!("Failed to write to Antigravity stdin: {error}"))
    }

    pub(crate) fn notify(&self, method: &str, params: Value) -> Result<(), String> {
        let frame = jsonrpc_notification(method, params);
        self.write_frame(&frame)
    }

    pub(crate) fn start_request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(u64, Receiver<Result<Value, JsonRpcError>>), String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = bounded(1);
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.insert(id, tx);
        }
        let frame = jsonrpc_request(id, method, params);
        if let Err(error) = self.write_frame(&frame) {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.remove(&id);
            return Err(error);
        }
        Ok((id, rx))
    }

    pub(crate) fn cancel_pending(&self, id: u64) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.remove(&id);
    }

    pub(crate) fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, AcpRpcError> {
        let (id, rx) = self
            .start_request(method, params)
            .map_err(AcpRpcError::Write)?;
        match rx.recv_timeout(timeout) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(rpc_err)) => Err(AcpRpcError::Rpc(rpc_err)),
            Err(RecvTimeoutError::Timeout) => {
                self.cancel_pending(id);
                Err(AcpRpcError::Timeout(format!(
                    "Antigravity ACP `{method}` timed out after {}s",
                    timeout.as_secs()
                )))
            }
            Err(RecvTimeoutError::Disconnected) => {
                let tail = self.stderr_text();
                let suffix = if tail.is_empty() {
                    String::new()
                } else {
                    format!(": {tail}")
                };
                Err(AcpRpcError::Closed(format!(
                    "Antigravity exited while answering `{method}`{suffix}"
                )))
            }
        }
    }

    /// Dispatch a real turn's `session/prompt`, registering `active_prompt_id`
    /// before writing the JSON-RPC frame so a fast response cannot race ahead
    /// of registration.
    pub(crate) fn start_prompt(&self, params: Value) -> Result<u64, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut state = self.turn_state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(why) = &state.retired {
                return Err(format!(
                    "This Antigravity process takes no more messages ({why}); the conversation continues in a new process resumed by its id"
                ));
            }
            if state.in_flight || state.active_prompt_id.is_some() {
                return Err(
                    "An Antigravity ACP turn is already in flight; cannot overlap session/prompt"
                        .to_string(),
                );
            }
            state.in_flight = true;
            state.active_prompt_id = Some(id);
            state.interrupt_cause = None;
            state.denied_permission = None;
        }
        let frame = jsonrpc_request(id, "session/prompt", params);
        if let Err(error) = self.write_frame(&frame) {
            let mut state = self.turn_state.lock().unwrap_or_else(|e| e.into_inner());
            if state.active_prompt_id == Some(id) {
                state.in_flight = false;
                state.active_prompt_id = None;
            }
            self.turn_settle_cv.notify_all();
            return Err(error);
        }
        Ok(id)
    }

    pub(crate) fn close_stdin(&self) {
        let mut guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        guard.take();
    }
}

#[allow(clippy::too_many_arguments)]
fn run_stdout_loop(
    mut stdout: Box<dyn BufRead + Send>,
    writer: Arc<Mutex<Option<Box<dyn Write + Send>>>>,
    pending: Arc<Mutex<PendingMap>>,
    in_warmup: Arc<AtomicBool>,
    stderr_tail: Arc<Mutex<Vec<String>>>,
    turn_state: Arc<Mutex<TurnState>>,
    turn_settle_cv: Arc<Condvar>,
    permissions: Arc<Mutex<Vec<RecordedPermission>>>,
    allowed_servers: Vec<String>,
    event_tx: Sender<SessionEvent>,
) {
    let mut mapper = AgyEventMapper::new(allowed_servers.clone());
    let mut line = String::new();

    loop {
        line.clear();
        match stdout.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) => {
                log::warn!("agy acp: stdout read failed: {error}");
                break;
            }
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let message = match parse_incoming_message(trimmed) {
            Ok(msg) => msg,
            Err(error) => {
                log::warn!("agy acp: ignoring malformed stdout line ({error}): {trimmed}");
                continue;
            }
        };

        match message {
            IncomingMessage::Request { id, method, params } => {
                let reply = if method == "session/request_permission" {
                    let req = parse_permission_request(id.clone(), params);
                    if in_warmup.load(Ordering::Acquire) {
                        log::warn!(
                            "agy acp: denied permission request for {:?} during cold-start warm-up; raw={}",
                            req.tool_name,
                            req.raw
                        );
                        let deny_option = req
                            .options
                            .iter()
                            .find(|opt| opt.kind == "reject_once")
                            .or_else(|| req.options.iter().find(|opt| opt.option_id == "deny"))
                            .map(|opt| opt.option_id.as_str());
                        permissions.lock().unwrap_or_else(|e| e.into_inner()).push(
                            RecordedPermission {
                                tool_name: req.tool_name,
                                allowed: false,
                            },
                        );
                        permission_response(id, deny_option)
                    } else {
                        let decision = evaluate_permission(
                            req.tool_name.as_deref(),
                            &allowed_servers,
                            &req.options,
                        );
                        match decision {
                            PermissionDecision::Allow { option_id } => {
                                permissions.lock().unwrap_or_else(|e| e.into_inner()).push(
                                    RecordedPermission {
                                        tool_name: req.tool_name,
                                        allowed: true,
                                    },
                                );
                                permission_response(id, Some(&option_id))
                            }
                            PermissionDecision::Deny { option_id, reason } => {
                                log::warn!(
                                    "agy acp: denied permission request for {:?}: {reason}; raw={}",
                                    req.tool_name,
                                    req.raw
                                );
                                {
                                    let mut state =
                                        turn_state.lock().unwrap_or_else(|e| e.into_inner());
                                    if state.in_flight && state.denied_permission.is_none() {
                                        state.denied_permission = Some(format!(
                                            "Antigravity permission denied for {}: {reason}",
                                            req.tool_name.as_deref().unwrap_or("unknown tool")
                                        ));
                                    }
                                }
                                permissions.lock().unwrap_or_else(|e| e.into_inner()).push(
                                    RecordedPermission {
                                        tool_name: req.tool_name,
                                        allowed: false,
                                    },
                                );
                                permission_response(id, option_id.as_deref())
                            }
                        }
                    }
                } else {
                    log::warn!(
                        "agy acp: unrecognized server request `{method}` (id={id}); params={params}"
                    );
                    method_not_found_response(id, &method)
                };
                write_reply(&writer, &reply);
            }
            IncomingMessage::Notification { method, params } => {
                if method != "session/update" {
                    log::debug!("agy acp: ignoring notification `{method}`");
                    continue;
                }
                if in_warmup.load(Ordering::Acquire) {
                    continue;
                }
                let expected_session = turn_state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .session_id
                    .clone();
                if expected_session.as_deref().is_none()
                    || params.get("sessionId").and_then(Value::as_str)
                        != expected_session.as_deref()
                {
                    log::warn!(
                        "agy acp: dropping foreign or missing session/update sessionId {:?}; expected {:?}",
                        params.get("sessionId"), expected_session
                    );
                    continue;
                }
                match parse_session_update(&params) {
                    Ok(update) => {
                        for event in mapper.map_update(update) {
                            if event_tx.send(event).is_err() {
                                return;
                            }
                        }
                    }
                    Err(error) => {
                        log::warn!(
                            "agy acp: ignoring malformed session/update ({error}): {params}"
                        );
                    }
                }
            }
            IncomingMessage::Response { id, result } => {
                let numeric_id = id.as_u64();
                let is_active_prompt = {
                    let state = turn_state.lock().unwrap_or_else(|e| e.into_inner());
                    numeric_id.is_some() && state.active_prompt_id == numeric_id
                };
                if is_active_prompt {
                    let (interrupt_cause, denied_permission) = {
                        let mut state = turn_state.lock().unwrap_or_else(|e| e.into_inner());
                        state.active_prompt_id = None;
                        state.in_flight = false;
                        (state.interrupt_cause.take(), state.denied_permission.take())
                    };
                    let events = match result {
                        Ok(value) => match parse_prompt_result(value.clone()) {
                            Ok(parsed) => mapper.settle_prompt_result(parsed, interrupt_cause),
                            Err(error) => {
                                log::warn!(
                                    "agy acp: malformed session/prompt result ({error}); raw={value}"
                                );
                                mapper.settle_prompt_protocol_error(error)
                            }
                        },
                        Err(rpc_err) => mapper.settle_prompt_error(rpc_err),
                    };
                    for mut event in events {
                        if let (Some(denial), SessionEvent::TurnComplete { status, error, .. }) =
                            (&denied_permission, &mut event)
                        {
                            *status = crate::session::events::TurnStatus::Failed;
                            *error = Some(match error.take() {
                                Some(prior) => format!("{prior}; {denial}"),
                                None => denial.clone(),
                            });
                        }
                        let _ = event_tx.send(event);
                    }
                    turn_settle_cv.notify_all();
                } else if let Some(req_id) = numeric_id {
                    let waiter = {
                        let mut map = pending.lock().unwrap_or_else(|e| e.into_inner());
                        map.remove(&req_id)
                    };
                    if let Some(tx) = waiter {
                        let _ = tx.send(result);
                    } else {
                        log::debug!("agy acp: ignoring response for unknown request id {req_id}");
                    }
                } else {
                    log::warn!("agy acp: ignoring response with non-numeric id {id}");
                }
            }
        }
    }

    // Stdout closed: fail all pending RPC waiters and settle any in-flight turn.
    let had_active = {
        let state = turn_state.lock().unwrap_or_else(|e| e.into_inner());
        state.in_flight || state.active_prompt_id.is_some()
    };
    if had_active {
        thread::sleep(STDERR_EOF_SETTLE);
    }
    let stderr_text = stderr_tail
        .lock()
        .map(|lines| lines.join("\n"))
        .unwrap_or_default();

    {
        let mut map = pending.lock().unwrap_or_else(|e| e.into_inner());
        for (_, tx) in map.drain() {
            let message = if stderr_text.is_empty() {
                "Antigravity closed stdout before answering".to_string()
            } else {
                format!("Antigravity closed stdout before answering: {stderr_text}")
            };
            let _ = tx.send(Err(JsonRpcError {
                code: -32099,
                message: message.clone(),
                data: None,
                raw: json!({"eof": message}),
            }));
        }
    }

    let owed_interrupt = {
        let mut state = turn_state.lock().unwrap_or_else(|e| e.into_inner());
        state.retired = Some("Antigravity's stdout closed".to_string());
        if state.in_flight || state.active_prompt_id.is_some() {
            state.in_flight = false;
            state.active_prompt_id = None;
            Some(state.interrupt_cause.take())
        } else {
            None
        }
    };
    if let Some(interrupt_cause) = owed_interrupt {
        for event in mapper.settle_eof(&stderr_text, interrupt_cause) {
            let _ = event_tx.send(event);
        }
    }
    turn_settle_cv.notify_all();
    drop(event_tx);
}

fn write_reply(writer: &Arc<Mutex<Option<Box<dyn Write + Send>>>>, frame: &Value) {
    let Ok(mut line) = serde_json::to_string(frame) else {
        return;
    };
    line.push('\n');
    let mut guard = writer.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(stdin) = guard.as_mut() {
        if let Err(error) = stdin
            .write_all(line.as_bytes())
            .and_then(|()| stdin.flush())
        {
            log::warn!("agy acp: failed to write server-request reply: {error}");
        }
    }
}
