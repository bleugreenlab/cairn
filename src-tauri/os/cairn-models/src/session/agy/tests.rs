//! Unit tests for the Antigravity ACP session driver using an in-memory mock
//! ACP stdio child process.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use cairn_platform::services::process::{ChildProcess, SpawnConfig};
use crossbeam_channel::{unbounded, Receiver, Sender};
use serde_json::{json, Value};

use super::*;
use crate::interface::session::{
    AgyHome, AgySpec, ApprovalMode, Cli, CodexModels, SecretEnv, SessionStart,
};
use crate::session::events::{EventReader, SessionEvent, TurnStatus};
use crate::session::mcp::{McpServer, McpServers};
use crate::wire::agy_acp::ProviderRefusal;

// ---------------------------------------------------------------------------
// In-memory pipe + mock ACP child process
// ---------------------------------------------------------------------------

struct ChannelWriter {
    tx: Sender<Vec<u8>>,
}

impl Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.tx
            .send(buf.to_vec())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct ChannelReader {
    rx: Receiver<Vec<u8>>,
    buf: Vec<u8>,
    pos: usize,
}

impl Read for ChannelReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.pos >= self.buf.len() {
            match self.rx.recv() {
                Ok(chunk) if chunk.is_empty() => continue,
                Ok(chunk) => {
                    self.buf = chunk;
                    self.pos = 0;
                }
                Err(_) => return Ok(0),
            }
        }
        let n = (self.buf.len() - self.pos).min(out.len());
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

fn byte_pipe() -> (ChannelWriter, BufReader<ChannelReader>) {
    let (tx, rx) = unbounded();
    (
        ChannelWriter { tx },
        BufReader::new(ChannelReader {
            rx,
            buf: Vec::new(),
            pos: 0,
        }),
    )
}

struct MockChild {
    stdin: Option<Box<dyn Write + Send>>,
    stdout: Option<Box<dyn BufRead + Send>>,
    stderr: Option<Box<dyn BufRead + Send>>,
    killed: Arc<AtomicBool>,
}

impl ChildProcess for MockChild {
    fn id(&self) -> u32 {
        4242
    }

    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        self.stdin.take()
    }

    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.stdout.take()
    }

    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.stderr.take()
    }

    fn interrupt(&mut self) -> std::io::Result<()> {
        Ok(())
    }

    fn kill(&mut self) -> std::io::Result<()> {
        self.killed.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        // A killed process exits, as a real one does.
        Ok(self
            .killed
            .load(Ordering::SeqCst)
            .then(std::process::ExitStatus::default))
    }
}

/// cairn/8733: a handshake request agy never answered is a typed timeout,
/// carrying whether the process was reaped; an exit is not a timeout, and a
/// refusal agy wrote to stderr outranks the timeout's shape.
#[test]
fn a_handshake_timeout_is_typed_and_a_refusal_still_wins() {
    let text = "Antigravity ACP `session/resume` timed out after 30s";
    let resume = AgyStart::Resume {
        conversation_id: "conv".to_string(),
    };
    for reaped in [true, false] {
        assert_eq!(
            classify_open_error(
                "session/resume",
                &resume,
                AcpRpcError::Timeout(text.to_string()),
                "",
                reaped
            ),
            SessionError::HandshakeTimeout {
                text: text.to_string(),
                process_reaped: reaped,
            }
        );
    }
    assert!(matches!(
        classify_open_error(
            "session/new",
            &AgyStart::New,
            AcpRpcError::Closed("Antigravity exited while answering `session/new`".to_string()),
            "",
            true
        ),
        SessionError::Protocol(_)
    ));
    assert!(matches!(
        classify_open_error(
            "session/new",
            &AgyStart::New,
            AcpRpcError::Timeout(text.to_string()),
            "Authentication required",
            true
        ),
        SessionError::ProviderRefused { .. }
    ));
}

type ServerHandlerFn =
    Box<dyn Fn(BufReader<ChannelReader>, ChannelWriter, ChannelWriter) + Send + Sync>;

/// The readiness files the placed MCP config names, one per server: what
/// `cairn-cmd mcp` writes once agy spawns it and it answers `tools/list`.
#[derive(Clone, Default)]
struct ToolsListed(Arc<Mutex<Vec<String>>>);

impl ToolsListed {
    fn record(&self, mcp_config: &[u8]) {
        let config: Value = serde_json::from_slice(mcp_config).unwrap();
        *self.0.lock().unwrap() = config["mcpServers"]
            .as_object()
            .unwrap()
            .values()
            .map(|server| {
                server["env"][cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV]
                    .as_str()
                    .expect("every server is named a readiness file")
                    .to_string()
            })
            .collect();
    }

    fn files(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    /// Every server answers `tools/list`.
    fn list(&self) {
        for file in self.files() {
            std::fs::write(file, b"").unwrap();
        }
    }
}

struct MockAcpHost {
    spawned: Mutex<Vec<SpawnConfig>>,
    killed: Arc<AtomicBool>,
    handler: Arc<ServerHandlerFn>,
    tools: ToolsListed,
    /// Whether the servers list their tools as the process spawns, rather
    /// than when the handler says.
    lists_at_spawn: bool,
}

impl MockAcpHost {
    /// A host whose servers have listed their tools by the time the warm-up
    /// looks.
    fn new(
        handler: impl Fn(BufReader<ChannelReader>, ChannelWriter, ChannelWriter) + Send + Sync + 'static,
    ) -> Self {
        Self {
            spawned: Mutex::new(Vec::new()),
            killed: Arc::new(AtomicBool::new(false)),
            handler: Arc::new(Box::new(handler)),
            tools: ToolsListed::default(),
            lists_at_spawn: true,
        }
    }

    /// A host whose servers list their tools only when `handler` calls
    /// `tools.list()`, if ever.
    fn listing_when(
        tools: ToolsListed,
        handler: impl Fn(BufReader<ChannelReader>, ChannelWriter, ChannelWriter) + Send + Sync + 'static,
    ) -> Self {
        Self {
            tools,
            lists_at_spawn: false,
            ..Self::new(handler)
        }
    }
}

impl SessionHost for MockAcpHost {
    fn name(&self) -> &str {
        "test-mac"
    }

    fn resolve_cli(&self, _cli: Cli) -> Result<String, SessionError> {
        Err(SessionError::CliNotFound("unused".to_string()))
    }

    fn resolve_agy(&self) -> Result<String, SessionError> {
        Ok("/managed/agy".to_string())
    }

    fn prepare_agy(&self, _home: &str, residence: &str) -> Result<(), SessionError> {
        launch::prepare_tools_listed_dir(std::path::Path::new(residence))
            .map_err(SessionError::Setup)
    }

    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        self.spawned.lock().unwrap().push(config);
        if self.lists_at_spawn {
            self.tools.list();
        }
        let (c2s_w, c2s_r) = byte_pipe();
        let (s2c_w, s2c_r) = byte_pipe();
        let (err_w, err_r) = byte_pipe();
        let handler = Arc::clone(&self.handler);
        thread::spawn(move || handler(c2s_r, s2c_w, err_w));
        Ok(Box::new(MockChild {
            stdin: Some(Box::new(c2s_w)),
            stdout: Some(Box::new(s2c_r)),
            stderr: Some(Box::new(err_r)),
            killed: Arc::clone(&self.killed),
        }))
    }

    fn place_file(&self, _dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        if name == launch::MCP_CONFIG_FILE {
            self.tools.record(contents);
        }
        Ok("/tmp/placed".to_string())
    }

    fn prepare_codex_home(&self, _models: CodexModels<'_>) -> Result<String, SessionError> {
        Err(SessionError::Setup("unused".to_string()))
    }
}

fn send_json(w: &mut ChannelWriter, value: &Value) {
    let mut s = serde_json::to_string(value).unwrap();
    s.push('\n');
    let _ = w.write_all(s.as_bytes());
}

fn read_json(r: &mut BufReader<ChannelReader>) -> Option<Value> {
    let mut line = String::new();
    match r.read_line(&mut line) {
        Ok(0) | Err(_) => None,
        Ok(_) => serde_json::from_str(line.trim()).ok(),
    }
}

fn cairn_servers() -> McpServers {
    McpServers::new(vec![McpServer::cairn_stdio(
        "/bin/cairn-cmd",
        BTreeMap::from([(
            "CAIRN_HOME_URI".to_string(),
            "cairn://p/x/1/1/b".to_string(),
        )]),
    )])
    .unwrap()
}

/// A residence of its own for one test, kept: tests run in parallel.
fn fresh_residence() -> String {
    tempfile::tempdir()
        .unwrap()
        .keep()
        .join("agy")
        .to_string_lossy()
        .into_owned()
}

fn base_spec(start: SessionStart) -> SessionSpec {
    spec_in(start, &fresh_residence())
}

fn spec_in(start: SessionStart, residence: &str) -> SessionSpec {
    SessionSpec {
        start,
        model: Some("gemini-4-neon".to_string()),
        effort: Some("high".to_string()),
        approval: ApprovalMode::Ask,
        output_schema: None,
        cwd: residence.to_string(),
        env: BTreeMap::from([("CAIRN_RUN_ID".to_string(), "run-1".to_string())]),
        mcp: Some(cairn_servers()),
        secrets: SecretEnv::new(),
        account_id: None,
        provider: ProviderSpec::Agy(AgySpec {
            instructions: "You are a Cairn agent.".to_string(),
            home: AgyHome {
                private: "/Users/o/.cairn/agy-home".to_string(),
                runner_home: "/Users/o".to_string(),
                cairn_home: "/Users/o/.cairn".to_string(),
            },
        }),
    }
}

fn collect_until_turn_complete(reader: &mut EventReader) -> Vec<SessionEvent> {
    let mut out = Vec::new();
    let _ = reader.read(Instant::now() + Duration::from_secs(5), |ev| {
        let done = matches!(ev, SessionEvent::TurnComplete { .. });
        out.push(ev);
        if done {
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    });
    out
}

#[test]
fn plan_sets_acp_args_private_home_and_strips_foreign_identity_env() {
    let spec = base_spec(SessionStart::New {
        session_id: "s1".to_string(),
    });
    let planned = AgyCli::plan("/managed/agy", &spec).unwrap();
    assert_eq!(
        planned.config.args,
        vec![
            "acp",
            "--agent",
            "cairn-session",
            "--include-default-customizations=false"
        ]
    );
    assert_eq!(planned.model, "gemini-4-neon");
    assert_eq!(planned.effort.as_deref(), Some("high"));
    assert_eq!(
        planned.config.env.get("HOME").map(String::as_str),
        Some("/Users/o/.cairn/agy-home")
    );
    assert_eq!(
        planned
            .config
            .env
            .get("AGY_CLI_DISABLE_AUTO_UPDATE")
            .map(String::as_str),
        Some("true")
    );
    for key in FOREIGN_IDENTITY_ENV {
        assert!(
            planned.config.env_remove.contains(&key.to_string()),
            "{key} must be stripped"
        );
    }

    // Tool-free, output_schema, and secrets are all refused.
    let mut bad = base_spec(SessionStart::New {
        session_id: "s1".to_string(),
    });
    bad.mcp = None;
    assert!(AgyCli::plan("/managed/agy", &bad).is_err());

    let mut bad_schema = base_spec(SessionStart::New {
        session_id: "s1".to_string(),
    });
    bad_schema.output_schema = Some(json!({"type": "object"}));
    assert!(AgyCli::plan("/managed/agy", &bad_schema).is_err());
}

#[test]
fn warmup_runs_on_new_resume_and_fork_suppresses_updates_and_delivers_turn_one() {
    for (start, expected_open_method, expected_session_id) in [
        (
            SessionStart::New {
                session_id: "s-new".to_string(),
            },
            "session/new",
            "conv-new",
        ),
        (
            SessionStart::Resume {
                session_id: "s-res".to_string(),
                backend_id: "conv-old".to_string(),
            },
            "session/resume",
            "conv-old",
        ),
        (
            SessionStart::Fork {
                session_id: "s-fork".to_string(),
                source_backend_id: "conv-parent".to_string(),
            },
            "session/fork",
            "conv-forked",
        ),
    ] {
        let tools = ToolsListed::default();
        let tools_clone = tools.clone();
        let seen_methods = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_clone = Arc::clone(&seen_methods);
        let open_id = expected_session_id.to_string();

        let host = MockAcpHost::listing_when(tools, move |mut r, mut w, _err| {
            let mut warmup_prompt_id: Option<Value> = None;
            while let Some(msg) = read_json(&mut r) {
                let method = msg
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let id = msg.get("id").cloned();
                seen_clone.lock().unwrap().push(method.clone());

                match method.as_str() {
                    "initialize" => {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": id, "result": {"protocolVersion": 1}}),
                        );
                    }
                    "session/new" | "session/resume" | "session/fork" => {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": id, "result": {
                                "sessionId": open_id,
                                "_meta": {"antigravity": {"tier": {
                                    "id": "g1-ultra-lite-tier", "name": "Google AI Ultra"
                                }}}
                            }}),
                        );
                    }
                    "session/set_config_option" => {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": id, "result": {"configOptions": []}}),
                        );
                    }
                    "session/prompt" => {
                        let text = msg["params"]["prompt"][0]["text"].as_str().unwrap_or("");
                        if text == "." {
                            warmup_prompt_id = id;
                            // Emit a warm-up update that MUST be suppressed from SessionEvents!
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": open_id,
                                        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "WARMUP_LEAK"}}
                                    }
                                }),
                            );
                            // Simulate cairn-cmd mcp finishing tools/list.
                            tools_clone.list();
                        } else {
                            // Real Turn 1: thinking + text + tool permission + tool result + usage_update + prompt result.
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": open_id,
                                        "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}}
                                    }
                                }),
                            );
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": open_id,
                                        "update": {
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "call_1",
                                            "name": "mcp_cairn_read",
                                            "args": {"paths": ["file:README.md"]},
                                            "status": "in_progress"
                                        }
                                    }
                                }),
                            );
                            // Server-to-client permission requests (string id as measured!).
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "id": "perm-1",
                                    "method": "session/request_permission",
                                    "params": {
                                        "sessionId": open_id,
                                        "toolCall": {"toolCallId": "call_1", "name": "mcp_cairn_read"},
                                        "options": [
                                            {"optionId": "allow", "kind": "allow_once"},
                                            {"optionId": "deny", "kind": "reject_once"}
                                        ]
                                    }
                                }),
                            );
                            let perm_reply = read_json(&mut r).expect("permission reply");
                            assert_eq!(perm_reply["id"], json!("perm-1"));
                            assert_eq!(perm_reply["result"]["outcome"]["optionId"], json!("allow"));

                            // Duplicate tool_call_update(in_progress) then completed.
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": open_id,
                                        "update": {
                                            "sessionUpdate": "tool_call_update",
                                            "toolCallId": "call_1",
                                            "status": "completed",
                                            "content": [{"type": "content", "content": {"type": "text", "text": "# Cairn"}}]
                                        }
                                    }
                                }),
                            );
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": open_id,
                                        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Done!"}}
                                    }
                                }),
                            );
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": open_id,
                                        "update": {"sessionUpdate": "usage_update", "used": 3085, "size": 1048576}
                                    }
                                }),
                            );
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "stopReason": "end_turn",
                                        "usage": {
                                            "inputTokens": 5003,
                                            "outputTokens": 227,
                                            "cachedReadTokens": 721,
                                            "cachedWriteTokens": 0,
                                            "thoughtTokens": 86,
                                            "totalTokens": 5951
                                        }
                                    }
                                }),
                            );
                        }
                    }
                    "session/cancel" => {
                        if let Some(wid) = warmup_prompt_id.take() {
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "id": wid,
                                    "result": {"stopReason": "cancelled"}
                                }),
                            );
                        }
                    }
                    _ => {}
                }
            }
        });

        let mut launched = AgyCli
            .open(&host, base_spec(start))
            .expect("open acp session");
        assert_eq!(
            launched.facts.backend_session_id.as_deref(),
            Some(expected_session_id)
        );
        launched
            .control
            .as_any_mut()
            .downcast_mut::<AgyControl>()
            .unwrap()
            .set_warmup_timings(Duration::from_millis(10), Duration::from_secs(2));

        let mut reader = EventReader::new(launched.events).unwrap();
        launched
            .control
            .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
            .expect("open_turn");

        let events = collect_until_turn_complete(&mut reader);
        assert!(
            !events.iter().any(|ev| matches!(ev, SessionEvent::TextDelta { text, .. } if text.contains("WARMUP_LEAK"))),
            "warm-up updates must be suppressed: {events:?}"
        );
        assert!(events.iter().any(|ev| matches!(ev, SessionEvent::Started { backend_session_id: Some(id), .. } if id == expected_session_id)));
        assert!(events.iter().any(|ev| matches!(ev,
            SessionEvent::SubscriptionTier { provider, id: Some(id), name: Some(name) }
            if provider == AGY_PROVIDER && id == "g1-ultra-lite-tier" && name == "Google AI Ultra"
        )));
        assert!(events
            .iter()
            .any(|ev| matches!(ev, SessionEvent::ThinkingDelta { text } if text == "thinking")));
        assert!(events.iter().any(
            |ev| matches!(ev, SessionEvent::ToolCall { name, .. } if name == "mcp__cairn__read")
        ));
        assert!(events.iter().any(|ev| matches!(ev, SessionEvent::ToolResult { content, is_error: false, .. } if content == "# Cairn")));
        assert!(events
            .iter()
            .any(|ev| matches!(ev, SessionEvent::TextDelta { text, .. } if text == "Done!")));
        assert!(events.iter().any(|ev| matches!(
            ev,
            SessionEvent::ContextUsage {
                used_tokens: 3085,
                context_window: Some(1_048_576)
            }
        )));
        assert!(events.iter().any(|ev| matches!(ev, SessionEvent::TurnComplete { status: TurnStatus::Completed, usage: Some(u), .. } if u.prompt_tokens == Some(5724) && u.completion_tokens == Some(227) && u.reasoning_tokens == Some(86))));

        let methods = seen_methods.lock().unwrap().clone();
        assert_eq!(methods[0], "initialize");
        assert_eq!(methods[1], expected_open_method);
        assert!(methods.contains(&"session/cancel".to_string()));
    }
}

#[test]
fn warmup_times_out_cleanly_if_tools_are_never_listed() {
    let host = MockAcpHost::listing_when(ToolsListed::default(), move |mut r, mut w, _err| {
        while let Some(msg) = read_json(&mut r) {
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}));
                }
                "session/new" => {
                    send_json(
                        &mut w,
                        &json!({"jsonrpc": "2.0", "id": id, "result": {"sessionId": "s1"}}),
                    );
                }
                "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}));
                }
                _ => {}
            }
        }
    });

    let mut launched = AgyCli
        .open(
            &host,
            base_spec(SessionStart::New {
                session_id: "s".to_string(),
            }),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(10), Duration::from_millis(80));

    let err = launched
        .control
        .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
        .unwrap_err();
    assert!(err.contains("timed out"), "{err}");
}

const COLD_IMAGE: &str = "cairn://p/contract/1/images/2";
const WARM_IMAGE: &str = "cairn://p/contract/1/images/20";

fn stored_image(uri: &str) -> crate::wire::MessageImage {
    crate::wire::MessageImage {
        mime_type: "image/png".to_string(),
        bytes: b"never send these bytes".to_vec(),
        stored_uri: Some(uri.to_string()),
    }
}

#[test]
fn prompt_formats_missing_complete_image_addresses_in_attachment_order() {
    let third = "cairn://p/contract/1/images/3";
    let text = format!("Look at ![shot]({WARM_IMAGE}).");
    let mut content = MessageContent {
        text: text.clone(),
        images: vec![
            stored_image(COLD_IMAGE),
            stored_image(WARM_IMAGE),
            stored_image(COLD_IMAGE),
            stored_image(third),
        ],
    };
    for prompt_images in [false, true] {
        let prompt =
            AgyControl::format_prompt(&content, InputAuthor::Operator, prompt_images).unwrap();
        assert_eq!(prompt.text, format!("{text}\n\n{COLD_IMAGE}\n\n{third}"));
        // A repeated address is named once; each attachment keeps its block.
        assert_eq!(prompt.images.len(), if prompt_images { 4 } else { 0 });
    }
    for invalid in [None, Some("cairn://p/contract/1".to_string())] {
        content.images[0].stored_uri = invalid;
        for prompt_images in [false, true] {
            assert_eq!(
                AgyControl::format_prompt(&content, InputAuthor::Operator, prompt_images)
                    .err()
                    .unwrap(),
                "Antigravity ACP attachment has no readable Cairn image address"
            );
        }
    }
    for prompt_images in [false, true] {
        assert_eq!(
            AgyControl::format_prompt(
                &MessageContent::text(" "),
                InputAuthor::Cairn,
                prompt_images
            )
            .err()
            .unwrap(),
            "Antigravity ACP sessions cannot send an empty message"
        );
    }
}

/// An agy peer whose `initialize` result is `initialize`, recording the
/// `prompt` of every real (non-warm-up) `session/prompt` it completes.
fn prompt_recording_peer(
    initialize: Value,
    prompts: Arc<Mutex<Vec<Value>>>,
) -> impl Fn(BufReader<ChannelReader>, ChannelWriter, ChannelWriter) + Send + Sync + 'static {
    move |mut r, mut w, _err| {
        let mut warmup = None;
        while let Some(msg) = read_json(&mut r) {
            let id = msg["id"].clone();
            match msg["method"].as_str().unwrap_or("") {
                "initialize" => send_json(
                    &mut w,
                    &json!({"jsonrpc":"2.0","id":id,"result":initialize.clone()}),
                ),
                "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc":"2.0","id":id,"result":{}}))
                }
                "session/new" => send_json(
                    &mut w,
                    &json!({"jsonrpc":"2.0","id":id,"result":{"sessionId":"img"}}),
                ),
                "session/prompt" if msg["params"]["prompt"][0]["text"] == "." => {
                    assert_eq!(
                        msg["params"]["prompt"].as_array().map(Vec::len),
                        Some(1),
                        "the warm-up carries no image"
                    );
                    warmup = Some(id);
                }
                "session/prompt" => {
                    prompts
                        .lock()
                        .unwrap()
                        .push(msg["params"]["prompt"].clone());
                    send_json(
                        &mut w,
                        &json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn"}}),
                    );
                }
                "session/cancel" => {
                    if let Some(id) = warmup.take() {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
    }
}

fn image_bytes(uri: &str, bytes: &[u8]) -> crate::wire::MessageImage {
    crate::wire::MessageImage {
        mime_type: "image/png".to_string(),
        bytes: bytes.to_vec(),
        stored_uri: Some(uri.to_string()),
    }
}

/// Cold and warm prompts carry the text (addresses kept) and then one image
/// block per attachment exactly when `initialize` advertised images; without
/// the capability they are the text block alone.
#[test]
fn image_blocks_follow_the_text_only_when_initialize_advertises_them() {
    use base64::Engine;
    let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
    let cold = MessageContent {
        text: "cold".to_string(),
        images: vec![
            image_bytes(COLD_IMAGE, b"one"),
            image_bytes(WARM_IMAGE, b"two"),
        ],
    };
    let warm = MessageContent {
        text: String::new(),
        images: vec![
            image_bytes(WARM_IMAGE, b"three"),
            image_bytes(WARM_IMAGE, b"four"),
        ],
    };
    let cold_text = format!("cold\n\n{COLD_IMAGE}\n\n{WARM_IMAGE}");
    let warm_text = format!("{RELAYED_LABEL}\n\n{WARM_IMAGE}");
    let block = |uri: &str, bytes: &[u8]| json!({"type": "image", "mimeType": "image/png", "data": b64(bytes), "uri": uri});

    for (initialize, advertised) in [
        (
            json!({"agentCapabilities": {"promptCapabilities": {"image": true}}}),
            true,
        ),
        (
            json!({"agentCapabilities": {"promptCapabilities": {"image": false}}}),
            false,
        ),
        (json!({"protocolVersion": 1}), false),
    ] {
        let prompts = Arc::new(Mutex::new(Vec::new()));
        let host = MockAcpHost::new(prompt_recording_peer(initialize, Arc::clone(&prompts)));
        let mut launched = open_warming(&host, &fresh_residence(), Duration::from_secs(2));
        assert_eq!(
            launched
                .control
                .as_any_mut()
                .downcast_mut::<AgyControl>()
                .unwrap()
                .prompt_images(),
            advertised
        );
        let mut reader = EventReader::new(launched.events).unwrap();
        launched
            .control
            .open_turn(&cold, InputAuthor::Operator)
            .unwrap();
        collect_until_turn_complete(&mut reader);
        launched
            .control
            .send(&SessionInput {
                content: &warm,
                session_id: "s",
                author: InputAuthor::Cairn,
                parent_tool_use_id: None,
            })
            .unwrap();
        collect_until_turn_complete(&mut reader);

        let expected = if advertised {
            vec![
                json!([
                    {"type": "text", "text": cold_text},
                    block(COLD_IMAGE, b"one"),
                    block(WARM_IMAGE, b"two"),
                ]),
                json!([
                    {"type": "text", "text": warm_text},
                    block(WARM_IMAGE, b"three"),
                    block(WARM_IMAGE, b"four"),
                ]),
            ]
        } else {
            vec![
                json!([{"type": "text", "text": cold_text}]),
                json!([{"type": "text", "text": warm_text}]),
            ]
        };
        assert_eq!(*prompts.lock().unwrap(), expected);
    }
}

#[test]
fn soft_cancel_keeps_session_warm_and_serializes_next_turn() {
    let host = MockAcpHost::new(move |mut r, mut w, _err| {
        let mut active_id: Option<Value> = None;
        while let Some(msg) = read_json(&mut r) {
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/new" => send_json(
                    &mut w,
                    &json!({"jsonrpc": "2.0", "id": id, "result": {"sessionId": "s-warm"}}),
                ),
                "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/prompt" => {
                    let text = msg["params"]["prompt"][0]["text"].as_str().unwrap_or("");
                    if text == "." {
                        active_id = id;
                    } else if text.starts_with("turn-1") {
                        assert_eq!(
                            msg["params"]["prompt"],
                            json!([{"type": "text", "text": format!("turn-1\n\n![shot]({COLD_IMAGE})")}])
                        );
                        active_id = id;
                    } else {
                        assert_eq!(
                            msg["params"]["prompt"],
                            json!([{"type": "text", "text": format!("{RELAYED_LABEL}\n\n{WARM_IMAGE}")}])
                        );
                        send_json(
                            &mut w,
                            &json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "s-warm",
                                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "warm-ok"}}
                                }
                            }),
                        );
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": id, "result": {"stopReason": "end_turn"}}),
                        );
                    }
                }
                "session/cancel" => {
                    if let Some(pid) = active_id.take() {
                        // Small delay to verify `send()` waits for cancel settle.
                        thread::sleep(Duration::from_millis(30));
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": pid, "result": {"stopReason": "cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
    });

    let mut launched = AgyCli
        .open(
            &host,
            base_spec(SessionStart::New {
                session_id: "s".to_string(),
            }),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(10), Duration::from_secs(2));
    let mut reader = EventReader::new(launched.events).unwrap();

    launched
        .control
        .open_turn(
            &MessageContent {
                text: format!("turn-1\n\n![shot]({COLD_IMAGE})"),
                images: vec![stored_image(COLD_IMAGE)],
            },
            InputAuthor::Operator,
        )
        .unwrap();

    let disp = launched
        .control
        .interrupt(InterruptCause::OperatorStop)
        .unwrap();
    assert_eq!(disp, InterruptDisposition::SessionStays);

    // Immediately call send() before cancel settles; it must serialize cleanly.
    let msg2 = MessageContent {
        text: String::new(),
        images: vec![stored_image(WARM_IMAGE)],
    };
    launched
        .control
        .send(&SessionInput {
            content: &msg2,
            session_id: "s",
            author: InputAuthor::Cairn,
            parent_tool_use_id: None,
        })
        .unwrap();

    let first_turn = collect_until_turn_complete(&mut reader);
    assert!(first_turn.iter().any(|ev| matches!(
        ev,
        SessionEvent::TurnComplete {
            status: TurnStatus::Interrupted,
            ..
        }
    )));

    let second_turn = collect_until_turn_complete(&mut reader);
    assert!(second_turn
        .iter()
        .any(|ev| matches!(ev, SessionEvent::TextDelta { text, .. } if text == "warm-ok")));
    assert!(second_turn.iter().any(|ev| matches!(
        ev,
        SessionEvent::TurnComplete {
            status: TurnStatus::Completed,
            ..
        }
    )));

    // Live set_model updates model and thought_level via session/set_config_option.
    launched.control.set_model("gemini-4-carbon-low").unwrap();
    assert!(launched.control.set_permission_mode("yolo").is_err());
}

#[test]
fn open_time_signed_out_returns_provider_refused_and_kills_child() {
    let host = MockAcpHost::new(move |mut r, mut w, _err| {
        while let Some(msg) = read_json(&mut r) {
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/new" => {
                    send_json(
                        &mut w,
                        &json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {"code": -32000, "message": "Authentication required"}
                        }),
                    );
                }
                _ => {}
            }
        }
    });

    let err = match AgyCli.open(
        &host,
        base_spec(SessionStart::New {
            session_id: "s".to_string(),
        }),
    ) {
        Err(err) => err,
        Ok(_) => panic!("expected signed-out open to fail"),
    };
    assert_eq!(
        err,
        SessionError::ProviderRefused {
            refusal: ProviderRefusal::AuthenticationRequired,
            evidence: "Authentication required".to_string(),
        }
    );
    assert!(host.killed.load(Ordering::SeqCst));
}

#[test]
fn mid_turn_rpc_error_and_unknown_stop_reason_emit_refusal_and_failure() {
    let host = MockAcpHost::new(move |mut r, mut w, _err| {
        let mut warmup_id: Option<Value> = None;
        while let Some(msg) = read_json(&mut r) {
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/new" => send_json(
                    &mut w,
                    &json!({"jsonrpc": "2.0", "id": id, "result": {"sessionId": "s-err"}}),
                ),
                "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/prompt" => {
                    let text = msg["params"]["prompt"][0]["text"].as_str().unwrap_or("");
                    if text == "." {
                        warmup_id = id;
                    } else if text == "quota" {
                        send_json(
                            &mut w,
                            &json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {"code": -32001, "message": "RESOURCE_EXHAUSTED resets at 2026-12-08T19:53:36Z"}
                            }),
                        );
                    } else {
                        send_json(
                            &mut w,
                            &json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {"stopReason": "weird_future_reason"}
                            }),
                        );
                    }
                }
                "session/cancel" => {
                    if let Some(wid) = warmup_id.take() {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": wid, "result": {"stopReason": "cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
    });

    let mut launched = AgyCli
        .open(
            &host,
            base_spec(SessionStart::New {
                session_id: "s".to_string(),
            }),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(5), Duration::from_secs(2));
    let mut reader = EventReader::new(launched.events).unwrap();

    launched
        .control
        .open_turn(&MessageContent::text("quota"), InputAuthor::Operator)
        .unwrap();
    let events = collect_until_turn_complete(&mut reader);
    assert!(events.iter().any(|ev| matches!(
        ev,
        SessionEvent::ProviderRefused {
            refusal: ProviderRefusal::Quota { resets_at: Some(ts) },
            ..
        } if ts == "2026-12-08T19:53:36Z"
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SessionEvent::TurnComplete {
            status: TurnStatus::Failed,
            ..
        }
    )));

    let msg2 = MessageContent::text("other");
    launched
        .control
        .send(&SessionInput {
            content: &msg2,
            session_id: "s",
            author: InputAuthor::Operator,
            parent_tool_use_id: None,
        })
        .unwrap();
    let events2 = collect_until_turn_complete(&mut reader);
    assert!(events2.iter().any(|ev| matches!(
        ev,
        SessionEvent::TurnComplete {
            status: TurnStatus::Failed,
            error: Some(err),
            ..
        } if err.contains("weird_future_reason")
    )));
}

#[test]
fn mid_turn_send_waits_for_active_turn_without_overlapping_prompts() {
    let overlapped = Arc::new(AtomicBool::new(false));
    let overlapped_clone = Arc::clone(&overlapped);

    let host = MockAcpHost::new(move |mut r, w, _err| {
        let writer = Arc::new(std::sync::Mutex::new(w));
        let active_real_prompt = Arc::new(AtomicBool::new(false));
        let mut warmup_id: Option<Value> = None;
        let mut reply_handles = Vec::new();
        while let Some(msg) = read_json(&mut r) {
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = msg.get("id").cloned();
            match method {
                "initialize" => send_json(
                    &mut writer.lock().unwrap(),
                    &json!({"jsonrpc": "2.0", "id": id, "result": {}}),
                ),
                "session/new" => send_json(
                    &mut writer.lock().unwrap(),
                    &json!({"jsonrpc": "2.0", "id": id, "result": {"sessionId": "s-mid"}}),
                ),
                "session/set_config_option" => send_json(
                    &mut writer.lock().unwrap(),
                    &json!({"jsonrpc": "2.0", "id": id, "result": {}}),
                ),
                "session/prompt" => {
                    let text = msg["params"]["prompt"][0]["text"]
                        .as_str()
                        .unwrap_or("")
                        .to_string();
                    if text == "." {
                        warmup_id = id;
                    } else {
                        if active_real_prompt.swap(true, Ordering::SeqCst) {
                            overlapped_clone.store(true, Ordering::SeqCst);
                        }
                        if text == "turn-1" {
                            // Hold turn-1 open on a background thread so the
                            // server keeps reading stdin and immediately flags
                            // any overlapping session/prompt on the wire.
                            let writer_bg = Arc::clone(&writer);
                            let active_bg = Arc::clone(&active_real_prompt);
                            reply_handles.push(thread::spawn(move || {
                                thread::sleep(Duration::from_millis(80));
                                let mut w = writer_bg.lock().unwrap();
                                send_json(
                                    &mut w,
                                    &json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "s-mid",
                                            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "FIRST_DONE"}}
                                        }
                                    }),
                                );
                                active_bg.store(false, Ordering::SeqCst);
                                send_json(
                                    &mut w,
                                    &json!({"jsonrpc": "2.0", "id": id, "result": {"stopReason": "end_turn"}}),
                                );
                            }));
                        } else {
                            let mut w = writer.lock().unwrap();
                            send_json(
                                &mut w,
                                &json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "s-mid",
                                        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "SECOND_DONE"}}
                                    }
                                }),
                            );
                            active_real_prompt.store(false, Ordering::SeqCst);
                            send_json(
                                &mut w,
                                &json!({"jsonrpc": "2.0", "id": id, "result": {"stopReason": "end_turn"}}),
                            );
                        }
                    }
                }
                "session/cancel" => {
                    if let Some(wid) = warmup_id.take() {
                        send_json(
                            &mut writer.lock().unwrap(),
                            &json!({"jsonrpc": "2.0", "id": wid, "result": {"stopReason": "cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
        for handle in reply_handles {
            let _ = handle.join();
        }
    });

    let mut launched = AgyCli
        .open(
            &host,
            base_spec(SessionStart::New {
                session_id: "s".to_string(),
            }),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(5), Duration::from_secs(2));
    let mut reader = EventReader::new(launched.events).unwrap();

    launched
        .control
        .open_turn(&MessageContent::text("turn-1"), InputAuthor::Operator)
        .unwrap();

    // Immediately call send() while turn-1 is still in flight; it must wait for
    // turn-1 to settle rather than writing an overlapping session/prompt.
    let msg2 = MessageContent::text("turn-2");
    launched
        .control
        .send(&SessionInput {
            content: &msg2,
            session_id: "s",
            author: InputAuthor::Operator,
            parent_tool_use_id: None,
        })
        .unwrap();

    let first = collect_until_turn_complete(&mut reader);
    assert!(first
        .iter()
        .any(|ev| matches!(ev, SessionEvent::TextDelta { text, .. } if text == "FIRST_DONE")));
    assert!(first.iter().any(|ev| matches!(
        ev,
        SessionEvent::TurnComplete {
            status: TurnStatus::Completed,
            ..
        }
    )));

    let second = collect_until_turn_complete(&mut reader);
    assert!(second
        .iter()
        .any(|ev| matches!(ev, SessionEvent::TextDelta { text, .. } if text == "SECOND_DONE")));
    assert!(second.iter().any(|ev| matches!(
        ev,
        SessionEvent::TurnComplete {
            status: TurnStatus::Completed,
            ..
        }
    )));
    assert!(
        !overlapped.load(Ordering::SeqCst),
        "ACP must never receive overlapping session/prompt requests"
    );
}

#[test]
fn warmup_denies_even_cairn_mcp_permission_requests() {
    let tools = ToolsListed::default();
    let outcome_clone_tools = tools.clone();
    let warmup_perm_outcome = Arc::new(Mutex::new(None::<String>));
    let outcome_clone = Arc::clone(&warmup_perm_outcome);

    let host = MockAcpHost::listing_when(tools, move |mut r, mut w, _err| {
        let mut warmup_id: Option<Value> = None;
        while let Some(msg) = read_json(&mut r) {
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/new" => send_json(
                    &mut w,
                    &json!({"jsonrpc": "2.0", "id": id, "result": {"sessionId": "s-wperm"}}),
                ),
                "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc": "2.0", "id": id, "result": {}}))
                }
                "session/prompt" => {
                    let text = msg["params"]["prompt"][0]["text"].as_str().unwrap_or("");
                    if text == "." {
                        warmup_id = id;
                        // Even an mcp_cairn_write permission request during warm-up MUST be denied!
                        send_json(
                            &mut w,
                            &json!({
                                "jsonrpc": "2.0",
                                "id": "warmup-perm-1",
                                "method": "session/request_permission",
                                "params": {
                                    "sessionId": "s-wperm",
                                    "toolCall": {"toolCallId": "call_w", "name": "mcp_cairn_write"},
                                    "options": [
                                        {"optionId": "allow", "kind": "allow_once"},
                                        {"optionId": "deny", "kind": "reject_once"}
                                    ]
                                }
                            }),
                        );
                        let reply = read_json(&mut r).expect("warmup perm reply");
                        *outcome_clone.lock().unwrap() = reply["result"]["outcome"]["optionId"]
                            .as_str()
                            .map(str::to_string);
                        outcome_clone_tools.list();
                    } else {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": id, "result": {"stopReason": "end_turn"}}),
                        );
                    }
                }
                "session/cancel" => {
                    if let Some(wid) = warmup_id.take() {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc": "2.0", "id": wid, "result": {"stopReason": "cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
    });

    let mut launched = AgyCli
        .open(
            &host,
            base_spec(SessionStart::New {
                session_id: "s".to_string(),
            }),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(5), Duration::from_secs(2));
    let mut reader = EventReader::new(launched.events).unwrap();

    launched
        .control
        .open_turn(&MessageContent::text("real"), InputAuthor::Operator)
        .unwrap();
    let _ = collect_until_turn_complete(&mut reader);
    assert_eq!(
        warmup_perm_outcome.lock().unwrap().as_deref(),
        Some("deny"),
        "permission requests during warm-up must be denied even for mcp_cairn_*"
    );
}

fn scoped_acp_host() -> MockAcpHost {
    MockAcpHost::new(|mut r, mut w, _err| {
        let mut warmup = None;
        while let Some(msg) = read_json(&mut r) {
            let id = msg["id"].clone();
            match msg["method"].as_str().unwrap_or("") {
                "initialize" | "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc":"2.0","id":id,"result":{}}))
                }
                "session/new" | "session/resume" => send_json(
                    &mut w,
                    &json!({"jsonrpc":"2.0","id":id,"result":{"sessionId":"scoped"}}),
                ),
                "session/cancel" => {
                    if let Some(id) = warmup.take() {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"cancelled"}}),
                        );
                    }
                }
                "session/prompt" => {
                    let text = msg["params"]["prompt"][0]["text"].as_str().unwrap_or("");
                    if text == "." || text == "deny" {
                        send_json(
                            &mut w,
                            &json!({
                                "jsonrpc":"2.0","id":"permission","method":"session/request_permission",
                                "params":{"sessionId":"scoped","toolCall":{"toolCallId":"native","name":"run_command"},
                                "options":[{"optionId":"allow","kind":"allow_once"},{"optionId":"deny","kind":"reject_once"}]}
                            }),
                        );
                        let reply = read_json(&mut r).unwrap();
                        assert_eq!(reply["result"]["outcome"]["optionId"], "deny");
                    }
                    if text == "." {
                        warmup = Some(id);
                        continue;
                    }
                    // Assumption: agy ACP 1.5.23 does not normally multiplex sessions.
                    // Foreign and missing identities must nevertheless be rejected.
                    for (session, text) in [
                        (json!("foreign"), "FOREIGN"),
                        (Value::Null, "MISSING"),
                        (json!("scoped"), "LOCAL"),
                    ] {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc":"2.0","method":"session/update",
                            "params":{"sessionId":session,"update":{"sessionUpdate":"agent_message_chunk",
                            "content":{"type":"text","text":text}}}}),
                        );
                    }
                    // Assumption from the 1.5.23 measurement: usage is per prompt
                    // result, not cumulative across one process's prompts.
                    let tokens = if text == "second" { 7 } else { 19 };
                    send_json(
                        &mut w,
                        &json!({"jsonrpc":"2.0","id":id,"result":{
                        "stopReason":"end_turn","usage":{"inputTokens":tokens,"outputTokens":3,
                        "cachedReadTokens":0,"cachedWriteTokens":0,"thoughtTokens":0,"totalTokens":tokens+3}}}),
                    );
                }
                _ => {}
            }
        }
    })
}

fn open_scoped_acp(host: &MockAcpHost) -> LaunchedSession {
    let mut launched = AgyCli
        .open(
            host,
            base_spec(SessionStart::New {
                session_id: "s".into(),
            }),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(5), Duration::from_secs(2));
    launched
}

#[test]
fn scoped_acp_denial_fails_only_its_real_turn() {
    let host = scoped_acp_host();
    let mut launched = open_scoped_acp(&host);
    let mut reader = EventReader::new(launched.events).unwrap();
    for (text, expected) in [
        ("deny", TurnStatus::Failed),
        ("second", TurnStatus::Completed),
    ] {
        launched
            .control
            .open_turn(&MessageContent::text(text), InputAuthor::Operator)
            .unwrap();
        let events = collect_until_turn_complete(&mut reader);
        assert!(
            events.iter().any(|event| matches!(event,
            SessionEvent::TurnComplete {status, error, ..} if *status == expected
                && (expected != TurnStatus::Failed || error.as_deref().is_some_and(|error|
                    error.contains("permission denied") && error.contains("run_command"))))),
            "{events:?}"
        );
    }
    assert_eq!(host.spawned.lock().unwrap().len(), 1);
}

#[test]
fn scoped_acp_warmup_denial_does_not_leak_and_usage_is_per_turn() {
    let host = scoped_acp_host();
    let mut launched = open_scoped_acp(&host);
    let mut reader = EventReader::new(launched.events).unwrap();
    for (text, tokens) in [("first", 19), ("second", 7)] {
        launched
            .control
            .open_turn(&MessageContent::text(text), InputAuthor::Operator)
            .unwrap();
        let events = collect_until_turn_complete(&mut reader);
        assert!(
            events.iter().any(|event| matches!(event,
            SessionEvent::TurnComplete {status: TurnStatus::Completed, usage: Some(u), ..}
            if u.prompt_tokens == Some(tokens) && u.completion_tokens == Some(3))),
            "{events:?}"
        );
    }
    assert_eq!(host.spawned.lock().unwrap().len(), 1);
}

#[test]
fn scoped_acp_foreign_session_update_is_dropped() {
    let host = scoped_acp_host();
    let mut launched = open_scoped_acp(&host);
    let mut reader = EventReader::new(launched.events).unwrap();
    launched
        .control
        .open_turn(&MessageContent::text("first"), InputAuthor::Operator)
        .unwrap();
    let events = collect_until_turn_complete(&mut reader);
    assert!(events
        .iter()
        .any(|e| matches!(e, SessionEvent::TextDelta {text, ..} if text == "LOCAL")));
    assert!(!events.iter().any(|e| matches!(e, SessionEvent::TextDelta {text, ..} if text == "FOREIGN" || text == "MISSING")), "{events:?}");
}

#[test]
fn scoped_acp_resume_mismatch_fails_open() {
    let host = scoped_acp_host();
    let result = AgyCli.open(
        &host,
        base_spec(SessionStart::Resume {
            session_id: "s".into(),
            backend_id: "requested".into(),
        }),
    );
    assert!(matches!(result, Err(SessionError::Protocol(ref message))
        if message.contains("requested") && message.contains("scoped")));
    assert!(host.killed.load(Ordering::SeqCst));
}

#[test]
fn scoped_acp_eof_with_prompt_in_flight_never_completes() {
    let host = MockAcpHost::new(|mut r, mut w, _err| {
        let mut warmup = None;
        while let Some(msg) = read_json(&mut r) {
            let id = msg["id"].clone();
            match msg["method"].as_str().unwrap_or("") {
                "initialize" | "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc":"2.0","id":id,"result":{}}))
                }
                "session/new" => send_json(
                    &mut w,
                    &json!({"jsonrpc":"2.0","id":id,"result":{"sessionId":"scoped"}}),
                ),
                "session/prompt" => {
                    if msg["params"]["prompt"][0]["text"] == "." {
                        warmup = Some(id);
                    } else {
                        return;
                    }
                }
                "session/cancel" => {
                    if let Some(id) = warmup.take() {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
    });
    let mut launched = open_scoped_acp(&host);
    let mut reader = EventReader::new(launched.events).unwrap();
    launched
        .control
        .open_turn(&MessageContent::text("first"), InputAuthor::Operator)
        .unwrap();
    let events = collect_until_turn_complete(&mut reader);
    assert!(
        events.iter().any(|e| matches!(
            e,
            SessionEvent::TurnComplete {
                status: TurnStatus::Failed,
                ..
            }
        )),
        "{events:?}"
    );
    assert!(!events.iter().any(|e| matches!(
        e,
        SessionEvent::TurnComplete {
            status: TurnStatus::Completed,
            ..
        }
    )));
}

/// An agy peer that answers the handshake, settles the warm-up when it is
/// cancelled, and completes every real prompt. With `list`, its servers list
/// their tools that long after the warm-up prompt arrives.
fn warmup_peer(
    list: Option<(ToolsListed, Duration)>,
) -> impl Fn(BufReader<ChannelReader>, ChannelWriter, ChannelWriter) + Send + Sync + 'static {
    move |mut r, mut w, _err| {
        let mut warmup = None;
        while let Some(msg) = read_json(&mut r) {
            let id = msg["id"].clone();
            match msg["method"].as_str().unwrap_or("") {
                "initialize" | "session/set_config_option" => {
                    send_json(&mut w, &json!({"jsonrpc":"2.0","id":id,"result":{}}))
                }
                "session/new" => send_json(
                    &mut w,
                    &json!({"jsonrpc":"2.0","id":id,"result":{"sessionId":"peer"}}),
                ),
                "session/prompt" if msg["params"]["prompt"][0]["text"] == "." => {
                    warmup = Some(id);
                    if let Some((tools, after)) = list.clone() {
                        thread::spawn(move || {
                            thread::sleep(after);
                            tools.list();
                        });
                    }
                }
                "session/prompt" => send_json(
                    &mut w,
                    &json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn"}}),
                ),
                "session/cancel" => {
                    if let Some(id) = warmup.take() {
                        send_json(
                            &mut w,
                            &json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"cancelled"}}),
                        );
                    }
                }
                _ => {}
            }
        }
    }
}

fn open_warming(host: &MockAcpHost, residence: &str, ceiling: Duration) -> LaunchedSession {
    let mut launched = AgyCli
        .open(
            host,
            spec_in(
                SessionStart::New {
                    session_id: "s".into(),
                },
                residence,
            ),
        )
        .unwrap();
    launched
        .control
        .as_any_mut()
        .downcast_mut::<AgyControl>()
        .unwrap()
        .set_warmup_timings(Duration::from_millis(5), ceiling);
    launched
}

/// Servers that list their tools well after agy spawns them still make
/// Turn 1: the warm-up keeps looking for the files until its ceiling.
#[test]
fn warmup_waits_for_tools_listed_late_and_turn_one_proceeds() {
    let tools = ToolsListed::default();
    let late = Duration::from_millis(300);
    let host = MockAcpHost::listing_when(tools.clone(), warmup_peer(Some((tools, late))));
    let mut launched = open_warming(&host, &fresh_residence(), Duration::from_secs(5));
    let mut reader = EventReader::new(launched.events).unwrap();

    let started = Instant::now();
    launched
        .control
        .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
        .unwrap();
    assert!(started.elapsed() >= late, "{:?}", started.elapsed());
    let events = collect_until_turn_complete(&mut reader);
    assert!(
        events.iter().any(|e| matches!(
            e,
            SessionEvent::TurnComplete {
                status: TurnStatus::Completed,
                ..
            }
        )),
        "{events:?}"
    );
}

/// A readiness file from an earlier launch in the same residence never
/// counts, even when that launch's server writes it again after the new
/// launch has started.
#[test]
fn a_readiness_file_from_an_earlier_launch_never_counts() {
    let residence = fresh_residence();
    let first_tools = ToolsListed::default();
    let first_host = MockAcpHost::listing_when(
        first_tools.clone(),
        warmup_peer(Some((first_tools.clone(), Duration::ZERO))),
    );
    let mut first = open_warming(&first_host, &residence, Duration::from_secs(5));
    first
        .control
        .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
        .unwrap();
    let earlier = first_tools.files();
    assert!(!earlier.is_empty());
    assert!(earlier
        .iter()
        .all(|file| std::path::Path::new(file).exists()));

    let second_tools = ToolsListed::default();
    let second_host = MockAcpHost::listing_when(second_tools.clone(), warmup_peer(None));
    let mut second = open_warming(&second_host, &residence, Duration::from_millis(200));
    assert!(
        earlier
            .iter()
            .all(|file| !std::path::Path::new(file).exists()),
        "the earlier launch's files are cleared"
    );
    // The earlier process's server, still alive, answers tools/list late.
    first_tools.list();

    let err = second
        .control
        .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
        .unwrap_err();
    assert!(err.contains("timed out"), "{err}");
    assert!(second_tools
        .files()
        .iter()
        .all(|file| !earlier.contains(file)));
}
