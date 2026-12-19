//! Every provider launches through the cairn-models facet.
//!
//! A recording [`ModelRuntime`] replaces the facet's implementations: a
//! [`Complete`] that records and refuses, Claude and Codex providers that
//! record and hand back inert sessions, and a host that spawns nothing. Each
//! provider in the shipped catalog, plus a custom one, is then launched
//! through the ordinary `backend_for_name(key).start_session` path, and the
//! recorder must have seen it. A provider that answers decisions only
//! (TypeSafe) has its session launch refused and a decision asked instead.
//! Cairn inference is launched against a deployment placement holds resident,
//! so each request asks placement for its model by its real name and is sent
//! to that deployment under the engine's own name for it. A provider added to
//! the catalog without an adapter here fails, because `plan` has no answer for
//! it.

use std::io::Read;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use cairn_models::codex::app_server::AppServerClient;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire, Delivery,
};
use cairn_models::interface::session::{
    Cli, CodexModels, CodexServer, CodexSessionProvider, LaunchedSession, ProviderSpec,
    ServerLaunch, SessionControl, SessionError, SessionEvents, SessionFacts, SessionHost,
    SessionInput, SessionProvider, SessionSpec,
};
use cairn_models::interface::{ModelScope, Models};
use cairn_models::types::catalog::{
    claude_models, ProviderModelCatalog, ServedVerb, VerbKind, Wire, CUSTOM_KEY_PREFIX,
    PROVIDER_CATALOG,
};
use cairn_models::types::usage::{BillingUnit, Charge};
use cairn_models::wire::MessageContent;
use crossbeam_channel::{unbounded, Receiver, Sender};
use serde_json::{json, Value};

use super::decide::DecisionFailure;
use super::models::testing::seeded_orchestrator;
use super::models::ModelRuntime;
use super::Orchestrator;
use crate::agent_process::process::PauseIntent;
use crate::backends::{
    backend_for_name, launch, AgentPermissions, CompletionMessage, CompletionRequest,
    CompletionRole, SessionConfig, SessionStart,
};
use crate::credentials::{ActualTargetKind, ApiProvider, ClaudeAuth, CodexAuth, ProviderAuth};
use crate::models::{Fence, Model};
use cairn_core_base::identity::UserIdentity;

const CLAUDE_KEY: &str = "sk-ant-coverage-claude-key";
const CODEX_KEY: &str = "sk-coverage-codex-key";
const OPENROUTER_KEY: &str = "sk-or-coverage-key";
const OPENCODE_KEY: &str = "sk-oc-coverage-key";
const TYPESAFE_KEY: &str = "ts-coverage-key";
const WAIT: Duration = Duration::from_secs(20);
/// The project instructions every coverage launch carries, which each
/// backend's recorded launch prompt must hold as its `project` segment.
const PROJECT_DOCTRINE: &str = "Coverage project doctrine, read from the store at launch.";

/// The coverage deployment's model, by the real name runs name it by.
const INFERENCE_MODEL: &str = "coverage/Coverage-Chat";
/// The name the coverage deployment's engine answers to.
const INFERENCE_SERVED_NAME: &str = "coverage-engine-chat";
/// The coverage deployment's chat endpoint, on the dead loopback port the
/// other local providers' fixtures use: the engine probe a route takes is
/// refused at once, and nothing leaves the machine.
const INFERENCE_CHAT_URL: &str = "http://127.0.0.1:9/v1/chat/completions";

/// One request as it reached [`Complete`].
#[derive(Debug, Clone)]
struct Sent {
    key: String,
    delivery: &'static str,
    wire: Wire,
    /// The model id its body names.
    model: Option<String>,
    /// Where an OpenAI-chat request is posted.
    chat_url: Option<String>,
}

/// Everything the fakes saw, and the gate that holds an HTTP turn open.
#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<String>>,
    /// Every completion as it reached Complete, so a test can hold it against
    /// what the catalog declares and where its route says it goes.
    sent: Mutex<Vec<Sent>>,
    released: Mutex<bool>,
    gate: Condvar,
    /// Senders that keep each fake session's output open until the test ends.
    open_outputs: Mutex<Vec<Sender<Vec<u8>>>>,
    open_notifications: Mutex<Vec<Sender<Value>>>,
    /// The notification stream of the last app-server started, which a
    /// tool-free Codex turn answers on.
    server_notifications: Mutex<Option<Sender<Value>>>,
    /// The working directory of every tool-free one-shot and every Codex
    /// app-server started, which Cairn provisions under its scratch root.
    scratch_cwds: Mutex<Vec<String>>,
}

impl Recorder {
    fn record(&self, call: impl Into<String>) {
        self.calls.lock().unwrap().push(call.into());
    }

    fn saw(&self, call: &str) -> bool {
        self.count(call) > 0
    }

    fn count(&self, call: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| *seen == call)
            .count()
    }

    fn wait_for(&self, call: &str) {
        let deadline = Instant::now() + WAIT;
        while !self.saw(call) {
            assert!(
                Instant::now() < deadline,
                "never saw {call}; saw {:?}",
                self.calls.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Hold the calling HTTP turn until the test has looked at it.
    fn hold(&self) {
        let mut released = self.released.lock().unwrap();
        let deadline = Instant::now() + WAIT;
        while !*released && Instant::now() < deadline {
            released = self
                .gate
                .wait_timeout(released, Duration::from_millis(50))
                .unwrap()
                .0;
        }
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.gate.notify_all();
        self.open_outputs.lock().unwrap().clear();
        self.open_notifications.lock().unwrap().clear();
        self.server_notifications.lock().unwrap().take();
    }
}

/// What the scripted providers answer a tool-free one-shot with.
const CLAUDE_ANSWER: &str = "claude answer";
const CODEX_ANSWER: &str = "codex answer";
const SCHEMA_ANSWER: &str = r#"{"answer":"yes"}"#;

/// A tool-free Claude one-shot's stream-json: one terminal result, with a
/// structured output when the spec asked for a schema.
fn claude_one_shot_output(spec: &SessionSpec) -> Vec<u8> {
    let mut result = json!({
        "type": "result", "subtype": "success", "session_id": spec.start.session_id(),
        "is_error": false, "result": CLAUDE_ANSWER, "total_cost_usd": 0.02,
        "usage": {"input_tokens": 12, "output_tokens": 5,
                  "cache_creation_input_tokens": 100, "cache_read_input_tokens": 900}
    });
    if spec.output_schema.is_some() {
        result["structured_output"] = serde_json::from_str(SCHEMA_ANSWER).unwrap();
    }
    format!("{result}\n").into_bytes()
}

/// Answers a tool-free Codex turn on the shared server's notification stream,
/// the way the app-server would: the final message, usage, completion.
/// How many one-shot Codex threads the scripted provider has opened; each is
/// named by its number.
static ONE_SHOT_THREADS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

struct ScriptedCodexTurn {
    recorder: Arc<Recorder>,
    thread_id: String,
    answer: &'static str,
}

impl SessionControl for ScriptedCodexTurn {
    fn open_turn(
        &mut self,
        _content: &MessageContent,
        _author: cairn_models::interface::session::InputAuthor,
    ) -> Result<(), String> {
        self.recorder.record("codex:open_turn");
        let notify = self
            .recorder
            .server_notifications
            .lock()
            .unwrap()
            .clone()
            .expect("a shared server was started");
        let thread = self.thread_id.as_str();
        let counts = json!({"totalTokens": 70, "inputTokens": 60, "cachedInputTokens": 40,
            "outputTokens": 10, "reasoningOutputTokens": 0});
        for message in [
            json!({"method": "item/completed", "params": {"threadId": thread,
                "item": {"id": "m", "type": "agentMessage", "text": self.answer}}}),
            json!({"method": "thread/tokenUsage/updated", "params": {"threadId": thread,
                "tokenUsage": {"total": counts, "last": counts}}}),
            json!({"method": "turn/completed", "params": {"threadId": thread,
                "turn": {"id": "turn-1", "status": "completed"}}}),
        ] {
            notify.send(message).map_err(|error| error.to_string())?;
        }
        Ok(())
    }
    fn send(&mut self, _input: &SessionInput<'_>) -> Result<(), String> {
        Err("a one-shot takes one turn".to_string())
    }
    fn interrupt(
        &mut self,
        _cause: cairn_models::interface::session::InterruptCause,
    ) -> Result<cairn_models::interface::session::InterruptDisposition, String> {
        self.recorder.record("codex:interrupt");
        Ok(cairn_models::interface::session::InterruptDisposition::SessionStays)
    }
    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Ok(())
    }
    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Ok(())
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

struct RecordingComplete(Arc<Recorder>);

impl Complete for RecordingComplete {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let delivery = match call.delivery {
            Delivery::Stream { .. } => "stream",
            Delivery::Whole { .. } => "whole",
        };
        self.0.record(format!(
            "complete:{}:{}:{delivery}",
            call.wire.family(),
            call.wire.backend_key()
        ));
        self.0.sent.lock().unwrap().push(Sent {
            key: call.wire.backend_key().to_string(),
            delivery,
            wire: call.wire.wire(),
            model: call
                .body
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_string),
            chat_url: match &call.wire {
                CompletionWire::Chat(endpoint) => Some(endpoint.chat_url.clone()),
                _ => None,
            },
        });
        if delivery == "stream" {
            self.0.hold();
        }
        Err(CompletionError::Upstream("recorded, not sent".to_string()))
    }
}

struct RecordingControl {
    recorder: Arc<Recorder>,
    provider: &'static str,
}

impl SessionControl for RecordingControl {
    fn open_turn(
        &mut self,
        _content: &MessageContent,
        _author: cairn_models::interface::session::InputAuthor,
    ) -> Result<(), String> {
        self.recorder.record(format!("{}:open_turn", self.provider));
        Ok(())
    }
    fn send(&mut self, _input: &SessionInput<'_>) -> Result<(), String> {
        self.recorder.record(format!("{}:send", self.provider));
        Ok(())
    }
    fn interrupt(
        &mut self,
        _cause: cairn_models::interface::session::InterruptCause,
    ) -> Result<cairn_models::interface::session::InterruptDisposition, String> {
        self.recorder.record(format!("{}:interrupt", self.provider));
        Ok(cairn_models::interface::session::InterruptDisposition::SessionStays)
    }
    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Ok(())
    }
    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Ok(())
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// Output that stays open until the recorder releases it.
struct HeldOutput {
    rx: Receiver<Vec<u8>>,
}

impl Read for HeldOutput {
    fn read(&mut self, _out: &mut [u8]) -> std::io::Result<usize> {
        let _ = self.rx.recv();
        Ok(0)
    }
}

fn facts(
    spec: &SessionSpec,
    provider: &str,
    backend_session_id: &str,
    host: &dyn SessionHost,
) -> SessionFacts {
    SessionFacts {
        provider: provider.to_string(),
        backend_session_id: Some(backend_session_id.to_string()),
        account_id: spec.account_id.clone(),
        host: host.name().to_string(),
        model: spec.model.clone(),
    }
}

struct RecordingClaude(Arc<Recorder>);

impl SessionProvider for RecordingClaude {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        self.0.record("claude:open");
        if spec.secrets.contains_value(CLAUDE_KEY) {
            self.0.record("claude:credential");
        }
        if spec.mcp.is_none() {
            let ProviderSpec::Claude(claude) = &spec.provider else {
                panic!("a Claude launch opened a {:?}", spec.provider);
            };
            assert!(matches!(
                claude.mode,
                cairn_models::interface::session::ClaudeMode::OneShot { .. }
            ));
            assert!(claude.hook_settings.is_none());
            self.0.record("claude:tool_free");
            self.0.scratch_cwds.lock().unwrap().push(spec.cwd.clone());
            // Every launch names its home; whose home it is follows from the
            // credential it carries.
            if spec.secrets.names().any(|name| name == "CLAUDE_CONFIG_DIR") {
                let on_api_key = spec.secrets.names().any(|name| name == "ANTHROPIC_API_KEY");
                self.0.record(if on_api_key {
                    "claude:api_key_home"
                } else {
                    "claude:managed_home"
                });
            }
            return Ok(LaunchedSession {
                control: Box::new(RecordingControl {
                    recorder: self.0.clone(),
                    provider: "claude",
                }),
                events: SessionEvents::ClaudeStream {
                    stdout: Box::new(std::io::Cursor::new(claude_one_shot_output(&spec))),
                    stderr: None,
                },
                process: Arc::new(Mutex::new(None)),
                facts: facts(&spec, "claude", "claude-one-shot", host),
            });
        }
        let (tx, rx) = unbounded();
        self.0.open_outputs.lock().unwrap().push(tx);
        Ok(LaunchedSession {
            control: Box::new(RecordingControl {
                recorder: self.0.clone(),
                provider: "claude",
            }),
            events: SessionEvents::ClaudeStream {
                stdout: Box::new(std::io::BufReader::new(HeldOutput { rx })),
                stderr: None,
            },
            process: Arc::new(Mutex::new(None)),
            facts: facts(&spec, "claude", "claude-session", host),
        })
    }
}

/// What the Claude CLI answers when the account's holder has not accepted
/// updated consumer terms: a refusal only that account's holder can clear.
const TERMS_REFUSAL: &str = "API Error: 400 We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.";

/// [`TERMS_REFUSAL`] without the CLI's `API Error: 400` prefix: the provider's
/// own sentence, which a hold keeps as its reason.
const TERMS_SENTENCE: &str = "We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.";

/// A Claude CLI that refuses one-shots with [`TERMS_REFUSAL`]: on every
/// account, or only on the one named, answering on any other as
/// [`RecordingClaude`] does.
struct TermsRefusingClaude(Arc<Recorder>, Option<String>);

impl SessionProvider for TermsRefusingClaude {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        if self
            .1
            .as_ref()
            .is_some_and(|refusing| spec.account_id.as_ref() != Some(refusing))
        {
            return RecordingClaude(self.0.clone()).open(host, spec);
        }
        self.0.record("claude:refused");
        let result = json!({
            "type": "result", "subtype": "success", "session_id": spec.start.session_id(),
            "is_error": true, "result": TERMS_REFUSAL,
        });
        Ok(LaunchedSession {
            control: Box::new(RecordingControl {
                recorder: self.0.clone(),
                provider: "claude",
            }),
            events: SessionEvents::ClaudeStream {
                stdout: Box::new(std::io::Cursor::new(format!("{result}\n").into_bytes())),
                stderr: None,
            },
            process: Arc::new(Mutex::new(None)),
            facts: facts(&spec, "claude", "claude-refused", host),
        })
    }
}

/// An Antigravity CLI that records its launch and holds its stream open.
struct RecordingAgy(Arc<Recorder>);

impl SessionProvider for RecordingAgy {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        self.0.record("agy:open");
        let ProviderSpec::Agy(_) = &spec.provider else {
            panic!("an Antigravity launch opened a {:?}", spec.provider);
        };
        assert!(
            spec.mcp.is_some(),
            "an Antigravity session carries Cairn's tools"
        );
        assert!(
            spec.secrets.is_empty(),
            "Cairn gives Antigravity no credential"
        );
        let (tx, rx) = unbounded();
        self.0.open_outputs.lock().unwrap().push(tx);
        let (ev_tx, ev_rx) = unbounded();
        std::thread::spawn(move || {
            let _ = rx.recv();
            drop(ev_tx);
        });
        Ok(LaunchedSession {
            control: Box::new(RecordingControl {
                recorder: self.0.clone(),
                provider: "agy",
            }),
            events: SessionEvents::AgyAcp {
                events: ev_rx,
                stderr_tail: Arc::new(Mutex::new(Vec::new())),
            },
            process: Arc::new(Mutex::new(None)),
            facts: facts(&spec, "agy", "agy-conversation", host),
        })
    }
}

struct RecordingCodex(Arc<Recorder>);

impl SessionProvider for RecordingCodex {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        self.0.record("codex:open");
        let ProviderSpec::Codex(codex) = &spec.provider else {
            panic!("a Codex launch opened a {:?}", spec.provider);
        };
        if codex.tool_scope == cairn_models::interface::session::CodexToolScope::CairnOnly {
            self.0.record(match codex.server {
                CodexServer::Dedicated { .. } => "codex:cairn_only:dedicated",
                CodexServer::Shared(_) => "codex:cairn_only:shared",
            });
        }
        let (client, notifications) = match &codex.server {
            CodexServer::Dedicated { router, .. } => {
                self.0.record("codex:dedicated");
                let (tx, rx) = unbounded();
                self.0.open_notifications.lock().unwrap().push(tx);
                (router.client(), Some(rx))
            }
            CodexServer::Shared(router) => {
                self.0.record("codex:shared");
                (router.client(), None)
            }
        };
        if spec.mcp.is_none() {
            assert!(
                matches!(codex.server, CodexServer::Shared(_)),
                "a Codex one-shot runs on the pool"
            );
            self.0.record("codex:tool_free");
            self.0.scratch_cwds.lock().unwrap().push(spec.cwd.clone());
            // Codex names every thread it opens afresh, and a pooled server
            // fences a thread id until its release is confirmed, so each
            // one-shot thread here has its own id too.
            let thread_id = format!(
                "codex-one-shot-{}",
                ONE_SHOT_THREADS.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            );
            return Ok(LaunchedSession {
                control: Box::new(ScriptedCodexTurn {
                    recorder: self.0.clone(),
                    thread_id: thread_id.clone(),
                    answer: if spec.output_schema.is_some() {
                        SCHEMA_ANSWER
                    } else {
                        CODEX_ANSWER
                    },
                }),
                events: SessionEvents::CodexAppServer {
                    client,
                    notifications,
                    current_turn: Arc::new(Mutex::new(None)),
                },
                process: Arc::new(Mutex::new(None)),
                facts: facts(&spec, "codex", &thread_id, host),
            });
        }
        Ok(LaunchedSession {
            control: Box::new(RecordingControl {
                recorder: self.0.clone(),
                provider: "codex",
            }),
            events: SessionEvents::CodexAppServer {
                client,
                notifications,
                current_turn: Arc::new(Mutex::new(None)),
            },
            process: Arc::new(Mutex::new(None)),
            facts: facts(&spec, "codex", "codex-thread", host),
        })
    }
}

impl CodexSessionProvider for RecordingCodex {
    fn start_server(
        &self,
        _host: &dyn SessionHost,
        launch: ServerLaunch<'_>,
    ) -> Result<Arc<AppServerClient>, SessionError> {
        self.0.record("codex:start_server");
        self.0
            .scratch_cwds
            .lock()
            .unwrap()
            .push(launch.cwd.to_string());
        if launch
            .login
            .is_some_and(|login| login.expose()["apiKey"] == CODEX_KEY)
        {
            self.0.record("codex:login");
        }
        let (client, notifications) = AppServerClient::for_test_with_notifications(
            |_| Ok(json!({"result": {}})),
            Arc::new(Mutex::new(Vec::new())),
        );
        *self.0.server_notifications.lock().unwrap() = Some(notifications);
        Ok(Arc::new(client))
    }
}

/// A host that runs nothing.
struct InertHost;

impl SessionHost for InertHost {
    fn name(&self) -> &str {
        "coverage-host"
    }
    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        Ok(format!("/coverage/{cli:?}"))
    }
    fn spawn(
        &self,
        _config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        Err("a coverage launch must not spawn a process".to_string())
    }
    fn place_file(&self, dir: &str, name: &str, _contents: &[u8]) -> Result<String, String> {
        Ok(format!("{dir}/{name}"))
    }
    /// A clean host: no model catalog exists until a signed-in refresh writes
    /// one, which is what hardening the home needs.
    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        match models {
            CodexModels::Refresh { login: Some(_) } => Ok("/coverage/codex-home".to_string()),
            _ => Err(SessionError::Setup(
                "Codex did not produce a model catalog for hardening".to_string(),
            )),
        }
    }
}

/// The model a provider is launched with, and what its launch must show.
struct Plan {
    model: &'static str,
    /// Recorder calls the launch must produce.
    launch: Vec<String>,
    /// The one-shot completion call, for providers that serve one.
    one_shot: Option<String>,
    /// Whether the session has a warm writer to send to and interrupt.
    warm: Option<&'static str>,
    /// For a provider that answers decisions only: the call a decision must
    /// make. Its session launch must be refused instead.
    decide: Option<String>,
    /// For a provider that also answers decisions over a logprobs route: the
    /// call admitting a decision must make, probing that route.
    logprobs_decide: Option<String>,
    /// For a provider that routes each request to the deployment serving its
    /// model: where every request must arrive, and under which name.
    routed: Option<Routed>,
}

/// Where a routed provider's every request must arrive.
struct Routed {
    chat_url: &'static str,
    /// The engine's own name for the model, which an alias is sent as.
    model: &'static str,
}

fn plan(key: &str) -> Plan {
    let http = |model: &'static str, key: &str| Plan {
        model,
        launch: vec![format!("complete:chat:{key}:stream")],
        one_shot: Some(format!("complete:chat:{key}:whole")),
        warm: None,
        decide: None,
        logprobs_decide: None,
        routed: None,
    };
    match key {
        "claude" => Plan {
            model: "sonnet",
            launch: vec![
                "claude:open".into(),
                "claude:credential".into(),
                "claude:open_turn".into(),
            ],
            one_shot: None,
            warm: Some("claude"),
            decide: None,
            logprobs_decide: None,
            routed: None,
        },
        "codex" => Plan {
            model: "gpt-coverage",
            launch: vec![
                "codex:start_server".into(),
                "codex:login".into(),
                "codex:open".into(),
                "codex:dedicated".into(),
                "codex:open_turn".into(),
            ],
            one_shot: None,
            warm: Some("codex"),
            decide: None,
            logprobs_decide: None,
            routed: None,
        },
        // A session only: no one-shot, no decision.
        "agy" => Plan {
            model: "gemini-4-neon-high",
            launch: vec!["agy:open".into(), "agy:open_turn".into()],
            one_shot: None,
            warm: Some("agy"),
            decide: None,
            logprobs_decide: None,
            routed: None,
        },
        "openrouter" => http("openai/gpt-coverage", key),
        "opencode-go" => http("glm-coverage", key),
        "typesafe" => Plan {
            model: "jev-1.14.0",
            launch: Vec::new(),
            one_shot: None,
            warm: None,
            decide: Some(format!("complete:systemone:{key}:whole")),
            logprobs_decide: None,
            routed: None,
        },
        "ollama" => http("qwen3:32b", key),
        "actual" => http("coverage-model", key),
        // Launched by alias against the deployment `seed_inference` stands up.
        "inference" => Plan {
            logprobs_decide: Some(format!("complete:chat:{key}:whole")),
            routed: Some(Routed {
                chat_url: INFERENCE_CHAT_URL,
                model: INFERENCE_SERVED_NAME,
            }),
            ..http(INFERENCE_MODEL, key)
        },
        custom if custom.starts_with(CUSTOM_KEY_PREFIX) => http("qwen3.8-27b", custom),
        other => panic!(
            "provider {other} is in the shipped catalog but has no launch coverage: give it an \
             adapter over the cairn-models facet and a plan here"
        ),
    }
}

async fn orchestrator(recorder: &Arc<Recorder>) -> (Orchestrator, String) {
    let mut orch = seeded_orchestrator().await;
    orch.models_runtime = ModelRuntime {
        complete: Arc::new(RecordingComplete(recorder.clone())),
        claude: Arc::new(RecordingClaude(recorder.clone())),
        codex: Arc::new(RecordingCodex(recorder.clone())),
        agy: Arc::new(RecordingAgy(recorder.clone())),
        host: Arc::new(InertHost),
        ..orch.models_runtime.clone()
    };
    for (provider, label, auth) in [
        (
            ApiProvider::OpenRouter,
            "OpenRouter",
            ProviderAuth::ApiKey {
                value: OPENROUTER_KEY.into(),
            },
        ),
        (
            ApiProvider::OpenCode,
            "OpenCode Go",
            ProviderAuth::ApiKey {
                value: OPENCODE_KEY.into(),
            },
        ),
        (
            ApiProvider::TypeSafe,
            "TypeSafe",
            ProviderAuth::ApiKey {
                value: TYPESAFE_KEY.into(),
            },
        ),
        (
            ApiProvider::Ollama,
            "Ollama box",
            ProviderAuth::BaseUrl {
                url: "http://127.0.0.1:9".into(),
            },
        ),
        (
            ApiProvider::Actual,
            "Actual box",
            ProviderAuth::ActualTarget {
                kind: ActualTargetKind::Local,
                base_url: "http://127.0.0.1:9".into(),
                api_key: None,
                cluster_id: None,
            },
        ),
    ] {
        orch.add_account(provider, label.into(), auth, None)
            .unwrap();
    }
    // A decision offer is selected among installed providers only.
    let mut enabled = orch.enabled_providers();
    enabled.push("typesafe".to_string());
    orch.update_settings(crate::models::UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    let mut glm = claude_models().remove(0);
    glm.id = "glm-coverage".into();
    glm.model = "glm-coverage".into();
    glm.supported_parameters = vec!["tools".into()];
    glm.serves = Some(ServedVerb::conversation(Wire::OpenAiChatCompletions));
    orch.model_catalog.write().unwrap().insert(
        "opencode-go".to_string(),
        ProviderModelCatalog {
            backend: "opencode-go".to_string(),
            models: vec![glm],
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        },
    );
    // What a keyed TypeSafe refresh always carries.
    orch.model_catalog.write().unwrap().insert(
        "typesafe".to_string(),
        ProviderModelCatalog {
            backend: "typesafe".to_string(),
            models: crate::backends::typesafe::declared_models(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        },
    );
    let custom = orch
        .list_accounts(None)
        .into_iter()
        .find(|account| account.label == "DGX Spark")
        .expect("the seeded custom provider")
        .id;
    (orch, format!("{CUSTOM_KEY_PREFIX}{custom}"))
}

/// One cairn-inference deployment of [`INFERENCE_MODEL`], whose engine answers
/// to [`INFERENCE_SERVED_NAME`], which the act side holds healthy, so placement
/// adopts it as a resident and answers a request on the pass that makes it.
/// Nothing probes it here: no head is attached. The built-in provider's catalog
/// is refreshed, which installs it, so a decision can be offered on it without
/// the workspace enabling anything.
async fn seed_inference(orch: &Orchestrator) {
    seed_inference_declaring(orch, "").await;
}

/// [`seed_inference`] with `profile` (indented profile keys, each line
/// beginning with a newline) added to the coverage profile.
async fn seed_inference_declaring(orch: &Orchestrator, profile: &str) {
    use cairn_common::executor_protocol::{GpuDevice, GpuMemory, GpuVendor, HostHealth};
    use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
    use cairn_db::turso::params;

    orch.fleet.seed_host_for_test(
        "coverage-box",
        HostHealth {
            gpus: Measurement::measured(
                1,
                vec![GpuDevice {
                    index: 0,
                    vendor: GpuVendor::Nvidia,
                    model: "coverage GPU".into(),
                    uuid: None,
                    cores: None,
                    memory: MeasurementReading::Measured {
                        value: GpuMemory::Discrete {
                            used_bytes: 0,
                            total_bytes: 1,
                        },
                    },
                    utilization_millis: MeasurementReading::Measured { value: 0 },
                }],
            ),
            ..HostHealth::default()
        },
    );

    let inventory = cairn_inference::Inventory::from_yaml(
        &r#"
models:
  - {name: coverage/Coverage-Chat}
profiles:
  - id: coverage-profile
    source: cairn
    model: {name: coverage/Coverage-Chat}
    servedName: coverage-engine-chat
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
deployments:
  - {id: coverage-deployment, source: cairn, profile: coverage-profile, machines: [coverage-box], head: coverage-box, apiPort: 9, apiPath: /v1, healthPath: /v1/models}
machines:
  - {name: coverage-box, source: cairn, address: 127.0.0.1}
"#
        .replace(
            "    requirements: {machines: 1}\n",
            &format!("    requirements: {{machines: 1}}{profile}\n"),
        ),
    )
    .unwrap();
    let mut rows: Vec<(&str, String, String)> = Vec::new();
    for model in inventory.models.values() {
        rows.push((
            "inference_models",
            model.name.clone(),
            serde_json::to_string(model).unwrap(),
        ));
    }
    for profile in inventory.profiles.values() {
        rows.push((
            "inference_profiles",
            profile.id.to_string(),
            serde_json::to_string(profile).unwrap(),
        ));
    }
    for deployment in inventory.deployments.values() {
        rows.push((
            "inference_deployments",
            deployment.id.to_string(),
            serde_json::to_string(deployment).unwrap(),
        ));
    }
    for machine in inventory.machines.values() {
        rows.push((
            "inference_machines",
            machine.name.to_string(),
            serde_json::to_string(machine).unwrap(),
        ));
    }
    let db = &orch.db.local;
    for (table, id, body) in rows {
        db.execute(
            format!(
                "INSERT INTO {table} (id, source, body_json, created_at, updated_at)
                 VALUES (?1, 'cairn', ?2, 1, 1)"
            ),
            params![id, body],
        )
        .await
        .unwrap();
    }
    let healthy = cairn_inference::control::Phase::Healthy {
        since_ms: 1,
        load_ms: None,
    };
    db.execute(
        "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
         VALUES ('coverage-deployment', ?1, NULL, 1)",
        params![serde_json::to_string(&healthy).unwrap()],
    )
    .await
    .unwrap();

    // Built in: nothing enables it, and what discovery finds installs it.
    assert!(!orch.provider_enabled(crate::backends::inference::INFERENCE_BACKEND_KEY));
    orch.refresh_provider_model_catalog_blocking(crate::backends::inference::INFERENCE_BACKEND_KEY);
}

fn identity() -> UserIdentity {
    UserIdentity {
        user_id: "coverage-user".into(),
        email: "coverage@example.com".into(),
        name: "Coverage".into(),
        claude_auth: Some(ClaudeAuth::ApiKey(CLAUDE_KEY.into())),
        codex_auth: Some(CodexAuth::ApiKey(CODEX_KEY.into())),
        github_token: None,
    }
}

pub(crate) fn config(
    run_id: &str,
    session_id: &str,
    model: &str,
    ephemeral: bool,
) -> SessionConfig {
    SessionConfig {
        run_id: run_id.to_string(),
        working_dir: "/tmp".to_string(),
        project_id: "project-coverage".to_string(),
        project_key: "COVERAGE".to_string(),
        prompt: "hi".to_string(),
        goal_objective: None,
        clear_native_goal: false,
        message_content: MessageContent::text("hi"),
        opening_author: cairn_models::interface::session::InputAuthor::Operator,
        system_prompt_content: None,
        system_prompt_dynamic_tail: None,
        // A launch's project segment as the store read it. `working_dir` is
        // not a checkout and holds no AGENTS.md: assembly must not look there.
        project_instructions: Some(PROJECT_DOCTRINE.to_string()),
        model: Some(Model::new(model)),
        session_start: SessionStart::New {
            session_id: session_id.to_string(),
        },
        mcp: crate::config::mcp_setup::stdio_attachment(
            "cairn-cmd",
            3849,
            None,
            "dev",
            None,
            "standard",
        ),
        mcp_bearer: Some(
            crate::callback::run_bearer::RunBearerBook::default()
                .mint(
                    run_id,
                    "cairn://p/COVERAGE/1/1/builder",
                    crate::callback::run_bearer::audience_for_host("127.0.0.1"),
                )
                .unwrap(),
        ),
        home_uri: "cairn://p/COVERAGE/1/1/builder".to_string(),
        max_thinking_tokens: None,
        reasoning_effort: None,
        service_tier: None,
        permissions: AgentPermissions::new(Fence::Allow),
        bidirectional: true,
        identity: Some(identity()),
        account_id: None,
        output_schema: None,
        prompt_profile: Default::default(),
        prepared_turn: None,
        is_ephemeral_call: ephemeral,
        held_at_gate: false,
    }
}

async fn seed_run(orch: &Orchestrator, run_id: &str, session_id: &str) {
    let (run_id, session_id) = (run_id.to_string(), session_id.to_string());
    orch.db
        .local
        .write(move |conn| {
            let (run_id, session_id) = (run_id.clone(), session_id.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO runs(id, status, session_id, created_at, updated_at)
                     VALUES (?1, 'starting', ?2, 1, 1)",
                    (run_id.as_str(), session_id.as_str()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

/// Every text value the launches could have written: events, runs, sessions.
async fn stored_text(orch: &Orchestrator) -> String {
    orch.db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut all = String::new();
                for sql in [
                    "SELECT COALESCE(group_concat(COALESCE(data, ''), ' '), '') FROM events",
                    "SELECT COALESCE(group_concat(COALESCE(error_message, '') || ' ' || COALESCE(exit_reason, ''), ' '), '') FROM runs",
                    "SELECT COALESCE(group_concat(COALESCE(backend_id, '') || ' ' || COALESCE(account_id, ''), ' '), '') FROM sessions",
                ] {
                    let mut rows = conn.query(sql, ()).await?;
                    if let Some(row) = rows.next().await? {
                        all.push_str(&row.get::<String>(0)?);
                        all.push(' ');
                    }
                }
                Ok(all)
            })
        })
        .await
        .unwrap()
}

fn view(orch: &Orchestrator, run_id: &str) -> cairn_models::interface::SessionView {
    orch.sessions()
        .into_iter()
        .find(|view| view.run_id == run_id)
        .unwrap_or_else(|| panic!("no live session for {run_id}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn every_catalog_provider_launches_through_the_facet() {
    let recorder = Arc::new(Recorder::default());
    let (orch, custom_key) = orchestrator(&recorder).await;
    seed_inference(&orch).await;
    let keys: Vec<String> = PROVIDER_CATALOG
        .iter()
        .map(|descriptor| descriptor.key.to_string())
        .chain(std::iter::once(custom_key.clone()))
        .collect();

    for key in &keys {
        let plan = plan(key);
        let run_id = format!("run-{key}");
        let session_id = format!("session-{key}");

        if let Some(call) = &plan.decide {
            // No session to launch: the door refuses it, and a decision
            // reaches Complete over the wire the catalog declares (checked
            // with the other launches below).
            let backend = backend_for_name(Some(key));
            let (launch_orch, launch_config, launch_key) = (
                orch.clone(),
                config(&run_id, &session_id, plan.model, false),
                key.clone(),
            );
            let refused = tokio::task::spawn_blocking(move || {
                launch::start_session(&launch_orch, &launch_key, backend.as_ref(), launch_config)
            })
            .await
            .unwrap();
            assert!(refused.is_err(), "{key} launched a session it cannot serve");
            let request = serde_json::from_value(json!({
                "model": format!("{key}/{}", plan.model),
                "input": "hi",
                "questions": [{"name": "greeting", "type": "predicate",
                               "instructions": "Is this a greeting?"}],
            }))
            .unwrap();
            let failed = orch.decide_named(None, request).await.unwrap_err();
            assert!(
                failed.to_string().contains("recorded, not sent"),
                "{key}: {failed}"
            );
            assert!(recorder.saw(call), "{key} decision did not reach Complete");
            continue;
        }

        seed_run(&orch, &run_id, &session_id).await;
        let backend = backend_for_name(Some(key));
        let (launch_orch, launch_config, launch_key) = (
            orch.clone(),
            config(&run_id, &session_id, plan.model, false),
            key.clone(),
        );
        tokio::task::spawn_blocking(move || {
            launch::start_session(&launch_orch, &launch_key, backend.as_ref(), launch_config)
        })
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("{key} did not launch: {error}"));
        for call in &plan.launch {
            recorder.wait_for(call);
        }
        // Every backend assembles the project segment from the launch's
        // instructions, whatever its working directory holds.
        wait_for_events(&orch, &run_id, "system:prompt", PROJECT_DOCTRINE).await;
        wait_for_events(&orch, &run_id, "system:prompt", r#""kind":"project""#).await;

        if let Some(provider) = plan.warm {
            let state = orch.process_state.clone();
            let (run, session) = (run_id.clone(), session_id.clone());
            tokio::task::spawn_blocking(move || {
                crate::backends::stdin::send_user_message(
                    &state,
                    &run,
                    &MessageContent::text("warm"),
                    &session,
                    None,
                    cairn_models::interface::session::InputAuthor::Operator,
                )
                .unwrap();
                crate::backends::stdin::send_interrupt(
                    &state,
                    &run,
                    PauseIntent::Reassert,
                    cairn_models::interface::session::InterruptCause::OperatorStop,
                )
                .unwrap();
            })
            .await
            .unwrap();
            assert!(recorder.saw(&format!("{provider}:send")), "{key} warm send");
            assert!(
                recorder.saw(&format!("{provider}:interrupt")),
                "{key} interrupt"
            );
        }

        if let Some(call) = plan.one_shot {
            let backend = backend_for_name(Some(key));
            let (one_shot_orch, model, one_shot_key) =
                (orch.clone(), plan.model.to_string(), key.clone());
            let outcome = tokio::task::spawn_blocking(move || {
                launch::complete(
                    &one_shot_orch,
                    &one_shot_key,
                    backend.as_ref(),
                    CompletionRequest {
                        system: None,
                        messages: vec![CompletionMessage {
                            role: CompletionRole::User,
                            content: "hi".to_string(),
                        }],
                        model,
                        project_id: None,
                        options: Default::default(),
                        output_schema: None,
                        timeout: Duration::from_secs(5),
                        requirements: Default::default(),
                    },
                )
            })
            .await
            .unwrap();
            assert!(outcome.is_err(), "{key}: the recorder refuses every call");
            assert!(recorder.saw(&call), "{key} one-shot did not reach Complete");
        }

        if let Some(call) = &plan.logprobs_decide {
            // Admitting the decision probes its logprobs route, which the
            // recorder refuses like every other call.
            let before = recorder.count(call);
            let request = serde_json::from_value(json!({
                "model": format!("{key}/{}", plan.model),
                "input": "hi",
                "questions": [{"name": "greeting", "type": "predicate",
                               "instructions": "Is this a greeting?"}],
            }))
            .unwrap();
            assert!(
                orch.decide_named(None, request).await.is_err(),
                "{key}: the recorder refuses every call"
            );
            assert!(
                recorder.count(call) > before,
                "{key} decision did not reach Complete"
            );
        }
    }

    // Every Cairn inference launch asked placement for its model by its real
    // name, which answered each from the resident it adopted.
    let requests = crate::fleet::models::store::load_every_request(&orch.db.local)
        .await
        .unwrap();
    let requesters: Vec<&str> = requests
        .iter()
        .map(|request| request.requester.as_str())
        .collect();
    for requester in [
        "cairn://p/COVERAGE/1/1/builder",
        "a completion",
        "a decision",
    ] {
        assert!(
            requesters.contains(&requester),
            "{requester} made no request: {requests:?}"
        );
    }
    for request in &requests {
        assert_eq!(request.model, INFERENCE_MODEL);
        assert_eq!(request.deployment.as_str(), "coverage-deployment");
        assert!(
            matches!(
                request.state,
                crate::fleet::models::requests::RequestState::Ready { .. }
            ),
            "{request:?}"
        );
    }

    // Every HTTP launch spoke a wire its catalog entry declares for the verb:
    // a session streams, a one-shot completes. The declaration is resolved as
    // an installed provider would resolve it, since not every provider here is
    // in the workspace's installed list.
    let catalog = orch.catalog(&ModelScope::default()).unwrap();
    let discovered = orch.model_catalog.read().unwrap().clone();
    let sent = recorder.sent.lock().unwrap().clone();
    assert!(!sent.is_empty(), "no HTTP launch reached Complete");
    for Sent {
        key,
        delivery,
        wire,
        model,
        chat_url,
    } in sent
    {
        let mut provider = catalog
            .providers
            .iter()
            .find(|provider| provider.descriptor.key == key.as_str())
            .unwrap_or_else(|| panic!("{key} is not in the catalog"))
            .clone();
        provider.models = discovered.get(&key).cloned();
        provider.serves = orch.provider_serves(&key, None);
        let verb = if plan(&key).decide.is_some() {
            VerbKind::Decide
        } else if delivery == "stream" {
            VerbKind::Session
        } else {
            VerbKind::Complete
        };
        let declared = provider.serves_for(plan(&key).model);
        assert!(
            declared
                .iter()
                .any(|served| served.verb.kind() == verb && served.wire == wire),
            "{key} sent a {verb} over {wire}, but its catalog entry declares {declared:?}"
        );
        if let Some(routed) = plan(&key).routed {
            assert_eq!(
                model.as_deref(),
                Some(routed.model),
                "{key} sent a {verb} under another name than its engine's"
            );
            assert_eq!(
                chat_url.as_deref(),
                Some(routed.chat_url),
                "{key} sent a {verb} somewhere other than its deployment"
            );
        }
    }
    assert!(
        recorder
            .sent
            .lock()
            .unwrap()
            .iter()
            .any(|sent| sent.key == "inference" && sent.delivery == "stream"),
        "no Cairn inference session reached Complete"
    );

    // The pooled Codex call path starts its server and opens its thread
    // through the same provider, on a shared server.
    seed_run(&orch, "run-codex-call", "session-codex-call").await;
    let (call_orch, call_config) = (
        orch.clone(),
        config("run-codex-call", "session-codex-call", "gpt-coverage", true),
    );
    tokio::task::spawn_blocking(move || {
        launch::start_session(
            &call_orch,
            "codex",
            backend_for_name(Some("codex")).as_ref(),
            call_config,
        )
    })
    .await
    .unwrap()
    .unwrap();
    recorder.wait_for("codex:shared");

    // A run held at Cairn's gate opens Cairn-only on its own server and on the
    // pool alike; no ordinary launch above did.
    assert!(
        !recorder.saw("codex:cairn_only:dedicated") && !recorder.saw("codex:cairn_only:shared"),
        "an ordinary Codex launch opened Cairn-only"
    );
    for (run, ephemeral, opened) in [
        ("run-codex-held", false, "codex:cairn_only:dedicated"),
        ("run-codex-held-call", true, "codex:cairn_only:shared"),
    ] {
        let session = format!("session-{run}");
        seed_run(&orch, run, &session).await;
        let mut held = config(run, &session, "gpt-coverage", ephemeral);
        held.held_at_gate = true;
        let held_orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            launch::start_session(
                &held_orch,
                "codex",
                backend_for_name(Some("codex")).as_ref(),
                held,
            )
        })
        .await
        .unwrap()
        .unwrap();
        recorder.wait_for(opened);
    }

    // Live sessions report their launch facts, not a database guess.
    assert_eq!(
        view(&orch, "run-claude").backend_session_id.as_deref(),
        Some("claude-session")
    );
    orch.process_state
        .set_backend_session_id("run-claude", "claude-confirmed");
    assert_eq!(
        view(&orch, "run-claude").backend_session_id.as_deref(),
        Some("claude-confirmed"),
        "the Claude reader's confirmation reaches the view"
    );
    let codex = view(&orch, "run-codex");
    assert_eq!(codex.backend_session_id.as_deref(), Some("codex-thread"));
    assert_eq!(codex.host, "coverage-host");
    let custom = view(&orch, &format!("run-{custom_key}"));
    assert_eq!(
        custom.account_id.as_deref(),
        custom_key.strip_prefix(CUSTOM_KEY_PREFIX),
        "an HTTP session names the account its connection chose"
    );
    assert_eq!(
        custom.backend_session_id.as_deref(),
        Some(format!("session-{custom_key}").as_str())
    );

    recorder.release();
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Secrets reached the providers (checked above) and nothing stored.
    let stored = stored_text(&orch).await;
    for secret in [
        CLAUDE_KEY,
        CODEX_KEY,
        OPENROUTER_KEY,
        OPENCODE_KEY,
        TYPESAFE_KEY,
    ] {
        assert!(!stored.contains(secret), "{secret} reached a stored row");
    }
}

fn one_shot_request(model: &str, output_schema: Option<Value>) -> CompletionRequest {
    CompletionRequest {
        system: None,
        messages: vec![CompletionMessage {
            role: CompletionRole::User,
            content: "hi".to_string(),
        }],
        model: model.to_string(),
        project_id: None,
        options: Default::default(),
        output_schema,
        timeout: Duration::from_secs(5),
        requirements: Default::default(),
    }
}

async fn complete_on(
    orch: &Orchestrator,
    key: &'static str,
    request: CompletionRequest,
) -> Result<crate::backends::CompletionOutcome, launch::LaunchError> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        launch::complete(&orch, key, backend_for_name(Some(key)).as_ref(), request)
    })
    .await
    .unwrap()
}

/// Rows a one-shot must never write.
async fn session_rows(orch: &Orchestrator) -> i64 {
    let mut total = 0;
    for table in ["runs", "sessions", "events"] {
        total += orch
            .db
            .local
            .query_opt_i64(format!("SELECT COUNT(*) FROM {table}"), ())
            .await
            .unwrap()
            .unwrap_or(0);
    }
    total
}

/// Claude and Codex serve a response as one tool-free round trip through the
/// facet, on the account Cairn routes to, with the credential only
/// subscription support presents, and without a run, session, or event.
#[tokio::test(flavor = "multi_thread")]
async fn claude_and_codex_serve_responses_through_the_facet() {
    use cairn_models::subscription::testing::TempHomes;

    let recorder = Arc::new(Recorder::default());
    let mut orch = super::models::testing::bare_orchestrator().await;
    orch.models_runtime = ModelRuntime {
        complete: Arc::new(RecordingComplete(recorder.clone())),
        claude: Arc::new(RecordingClaude(recorder.clone())),
        codex: Arc::new(RecordingCodex(recorder.clone())),
        agy: Arc::new(RecordingAgy(recorder.clone())),
        host: Arc::new(InertHost),
        ..orch.models_runtime.clone()
    };
    let homes = TempHomes::new(orch.config_dir.join("claude-profiles"));
    orch.subscriptions = Arc::new(homes.clone());
    orch.update_settings(crate::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string(), "codex".to_string()]),
        ..Default::default()
    })
    .unwrap();

    // With no account, both refuse, naming where to fix it, and nothing opens.
    for key in ["claude", "codex"] {
        let backend = backend_for_name(Some(key));
        let reason = backend
            .response_completion_availability(&orch, None)
            .unwrap_err();
        assert!(reason.contains("Settings → Providers"), "{key}: {reason}");
        assert!(complete_on(&orch, key, one_shot_request("m", None))
            .await
            .is_err());
    }
    // The default `sm` tier, the way thread era summaries ask for it.
    let era = crate::responses::parse_definition(
        "---\nname: Coverage\ndescription: a coverage response\ntimeout: 30s\n---\nSay hi",
    )
    .unwrap();
    let refused = crate::responses::invoke_definition(
        &orch,
        &era,
        &json!({}),
        "builtin:coverage",
        crate::responses::ResponseCaller::Internal {
            label: "coverage".into(),
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            refused,
            crate::responses::ResponseError::BackendUnavailable(_)
        ),
        "{refused:?}"
    );
    assert!(
        recorder.calls.lock().unwrap().is_empty(),
        "nothing launched"
    );

    // A signed-in Claude subscription, and an OpenAI API key for Codex.
    let profile = orch
        .add_account(
            ApiProvider::Anthropic,
            "Max".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    homes.sign_in(&profile.id);
    let openai = orch
        .add_account(
            ApiProvider::OpenAI,
            "OpenAI key".into(),
            ProviderAuth::ApiKey {
                value: CODEX_KEY.into(),
            },
            None,
        )
        .unwrap();
    for (key, model) in [("claude", "haiku"), ("codex", "gpt-coverage")] {
        let backend = backend_for_name(Some(key));
        backend
            .response_completion_availability(&orch, None)
            .unwrap_or_else(|error| panic!("{key}: {error}"));
        backend
            .response_model_availability(&orch, None, model)
            .unwrap_or_else(|error| panic!("{key}: {error}"));
    }
    orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
        backend: "claude".into(),
        models: cairn_models::types::catalog::claude_models(),
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    let capabilities = crate::responses::model_capabilities(&orch, None, None, None);
    let claude = capabilities
        .backends
        .iter()
        .find(|backend| backend.backend == "claude")
        .unwrap();
    assert!(claude.runnable, "{:?}", claude.unavailable_reason);
    assert!(claude
        .selections
        .iter()
        .any(|selection| selection.kind == "model" && selection.runnable));

    // Claude: text, and a schema's structured output as the answer.
    let plain = complete_on(&orch, "claude", one_shot_request("haiku", None))
        .await
        .unwrap();
    assert_eq!(plain.text, CLAUDE_ANSWER);
    assert_eq!(plain.account_id.as_deref(), Some(profile.id.as_str()));
    assert_eq!(plain.usage.prompt_tokens(), Some(1012), "the whole prompt");
    assert_eq!(
        plain.usage.quantity(Charge::Output, BillingUnit::Tokens),
        Some(5)
    );
    assert_eq!(
        plain.usage.cost_usd, None,
        "a subscription's cost is notional"
    );
    let schema = json!({"type": "object", "properties": {"answer": {"type": "string"}}});
    let structured = complete_on(
        &orch,
        "claude",
        one_shot_request("haiku", Some(schema.clone())),
    )
    .await
    .unwrap();
    assert_eq!(structured.parsed, Some(json!({"answer": "yes"})));
    assert_eq!(structured.text, SCHEMA_ANSWER);
    for call in ["claude:open", "claude:tool_free", "claude:managed_home"] {
        assert!(recorder.saw(call), "never saw {call}");
    }

    // Codex: a runless thread on the pool, signed in with the routed key.
    let codex = complete_on(&orch, "codex", one_shot_request("gpt-coverage", None))
        .await
        .unwrap();
    assert_eq!(codex.text, CODEX_ANSWER);
    assert_eq!(codex.account_id.as_deref(), Some(openai.id.as_str()));
    assert_eq!(codex.usage.prompt_tokens(), Some(60));
    assert_eq!(
        codex.usage.quantity(Charge::Output, BillingUnit::Tokens),
        Some(10)
    );
    let codex_structured = complete_on(
        &orch,
        "codex",
        one_shot_request("gpt-coverage", Some(schema)),
    )
    .await
    .unwrap();
    assert_eq!(codex_structured.parsed, Some(json!({"answer": "yes"})));
    for call in [
        "codex:start_server",
        "codex:login",
        "codex:open",
        "codex:shared",
        "codex:tool_free",
        "codex:open_turn",
    ] {
        assert!(recorder.saw(call), "never saw {call}");
    }
    let issued = ONE_SHOT_THREADS.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        (0..issued).all(|n| orch
            .codex_pool
            .binding_for_thread(&format!("codex-one-shot-{n}"))
            .is_none()),
        "a one-shot binds no run"
    );

    // A journaled response names its account, and nothing else was written.
    let journaled = crate::responses::invoke_definition(
        &orch,
        &era,
        &json!({}),
        "builtin:coverage",
        crate::responses::ResponseCaller::Internal {
            label: "coverage".into(),
        },
    )
    .await
    .unwrap();
    let rows = cairn_core_base::storage::list_response_invocations(
        &orch.db.local,
        "workspace",
        "builtin:coverage",
        10,
    )
    .await
    .unwrap();
    let row = rows
        .iter()
        .find(|row| row.seq == journaled.seq)
        .expect("the journaled row");
    assert_eq!(row.status, "ok");
    assert!(
        [profile.id.as_str(), openai.id.as_str()]
            .contains(&row.account_id.as_deref().unwrap_or("")),
        "the serving account is journaled: {:?}",
        row.account_id
    );
    assert_eq!(session_rows(&orch).await, 0);

    // Every working directory was provisioned in the fixture's private scratch
    // root, and none in the machine's own response scratch, whatever
    // `CAIRN_HOME` this process inherited.
    let pinned = cairn_common::scratch::scratch_root();
    let machine_responses = cairn_common::paths::cairn_home()
        .join("scratch")
        .join(".responses");
    let cwds = recorder.scratch_cwds.lock().unwrap().clone();
    assert!(!cwds.is_empty(), "no one-shot recorded a working directory");
    for cwd in &cwds {
        let cwd = std::path::Path::new(cwd);
        assert!(
            cwd.starts_with(&pinned),
            "{} is outside {}",
            cwd.display(),
            pinned.display()
        );
        assert!(
            !cwd.starts_with(&machine_responses),
            "{} is in the machine's response scratch",
            cwd.display()
        );
    }

    recorder.release();
}

/// The terms hold a refused account carries, if any.
fn terms_hold(orch: &Orchestrator, account_id: &str) -> Option<crate::credentials::AccountHold> {
    orch.get_credential_store()?
        .accounts
        .into_iter()
        .find(|account| account.id == account_id)?
        .health?
        .held
        .filter(|hold| hold.kind == crate::credentials::AccountHoldKind::TermsAcceptance)
}

/// A Claude one-shot the only account refuses until its owner accepts the
/// provider's updated terms holds that account and fails naming it and what
/// lifts the hold. A response asked of it afterwards is refused by routing
/// with the same account and act, without launching anything.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_claude_one_shot_names_the_account_it_ran_on() {
    use cairn_models::subscription::testing::TempHomes;

    let recorder = Arc::new(Recorder::default());
    let mut orch = super::models::testing::bare_orchestrator().await;
    orch.models_runtime = ModelRuntime {
        complete: Arc::new(RecordingComplete(recorder.clone())),
        claude: Arc::new(TermsRefusingClaude(recorder.clone(), None)),
        codex: Arc::new(RecordingCodex(recorder.clone())),
        agy: Arc::new(RecordingAgy(recorder.clone())),
        host: Arc::new(InertHost),
        ..orch.models_runtime.clone()
    };
    let homes = TempHomes::new(orch.config_dir.join("claude-profiles"));
    orch.subscriptions = Arc::new(homes.clone());
    orch.update_settings(crate::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string()]),
        ..Default::default()
    })
    .unwrap();
    let profile = orch
        .add_account(
            ApiProvider::Anthropic,
            "Max".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    homes.sign_in(&profile.id);

    match complete_on(&orch, "claude", one_shot_request("haiku", None)).await {
        Err(launch::LaunchError::Completion(failure)) => {
            let CompletionError::Upstream(message) = &failure.error else {
                panic!("expected the account's refusal, got {:?}", failure.error);
            };
            assert!(message.contains(TERMS_SENTENCE), "{message}");
            assert_eq!(failure.account_id.as_deref(), Some(profile.id.as_str()));
        }
        other => panic!("expected the account's refusal, got {other:?}"),
    }
    let hold = terms_hold(&orch, &profile.id).expect("the refusal held the account");
    assert_eq!(hold.detail, TERMS_SENTENCE);

    let definition = crate::responses::parse_definition(
        "---\nname: Refused\ndescription: a refused response\nmodels: [claude/haiku]\ntimeout: 30s\n---\nSay hi",
    )
    .unwrap();
    let refused = crate::responses::invoke_definition(
        &orch,
        &definition,
        &json!({}),
        "builtin:refused",
        crate::responses::ResponseCaller::Internal {
            label: "coverage".into(),
        },
    )
    .await
    .unwrap_err();
    let refused = refused.to_string();
    assert!(refused.contains(TERMS_SENTENCE), "{refused}");
    assert!(refused.contains(&profile.id), "{refused}");
    let rows = cairn_core_base::storage::list_response_invocations(
        &orch.db.local,
        "workspace",
        "builtin:refused",
        10,
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "failed");
    assert_eq!(
        recorder
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| *call == "claude:refused")
            .count(),
        1,
        "the held account was not launched again"
    );
}

/// The account routing prefers because its usage is untouched is the one
/// whose owner has not accepted the provider's updated terms. Its refusal
/// holds it, and the same call is answered on the next account.
#[tokio::test(flavor = "multi_thread")]
async fn a_terms_refused_claude_one_shot_is_served_on_the_next_account() {
    use cairn_models::subscription::testing::TempHomes;
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};

    let recorder = Arc::new(Recorder::default());
    let mut orch = super::models::testing::bare_orchestrator().await;
    let homes = TempHomes::new(orch.config_dir.join("claude-profiles"));
    orch.subscriptions = Arc::new(homes.clone());
    orch.update_settings(crate::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string()]),
        ..Default::default()
    })
    .unwrap();
    let add = |label: &str, remaining: f64| {
        let account = orch
            .add_account(
                ApiProvider::Anthropic,
                label.into(),
                ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap();
        homes.sign_in(&account.id);
        orch.record_account_health(
            &account.id,
            vec![ProviderUsageWindow {
                id: "session".into(),
                label: "session".into(),
                scope: ProviderUsageScope::Session,
                scope_target: None,
                used_percent: 100.0 - remaining,
                remaining_percent: remaining,
                resets_at: None,
                reset_at_text: None,
                window_duration_mins: None,
            }],
            None,
        )
        .unwrap();
        account.id
    };
    let fresh = add("Fresh", 100.0);
    let healthy = add("Healthy", 10.0);
    orch.models_runtime = ModelRuntime {
        complete: Arc::new(RecordingComplete(recorder.clone())),
        claude: Arc::new(TermsRefusingClaude(recorder.clone(), Some(fresh.clone()))),
        codex: Arc::new(RecordingCodex(recorder.clone())),
        agy: Arc::new(RecordingAgy(recorder.clone())),
        host: Arc::new(InertHost),
        ..orch.models_runtime.clone()
    };

    let served = complete_on(&orch, "claude", one_shot_request("haiku", None))
        .await
        .expect("the healthy account answers");
    assert_eq!(served.account_id.as_deref(), Some(healthy.as_str()));
    assert!(
        recorder.saw("claude:refused"),
        "the fresh account was tried first"
    );
    assert!(terms_hold(&orch, &fresh).is_some());
    assert!(terms_hold(&orch, &healthy).is_none());

    recorder.calls.lock().unwrap().clear();
    let again = complete_on(&orch, "claude", one_shot_request("haiku", None))
        .await
        .expect("the healthy account answers again");
    assert_eq!(again.account_id.as_deref(), Some(healthy.as_str()));
    assert!(
        !recorder.saw("claude:refused"),
        "routing skipped the held account"
    );
    recorder.release();
}

/// A decision is answered only by a decision-capable offer. A subscription-only
/// workspace refuses with the fixes and launches nothing (no CLI, no Response);
/// a Decisions provider is asked over the Decisions wire, whole and unstreamed;
/// and a custom chat server is offered as a logprobs route.
#[tokio::test(flavor = "multi_thread")]
async fn decisions_launch_only_on_a_decision_capable_offer() {
    use crate::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling};
    use crate::models::decision::{DecisionNode, MeasuredBy};
    use cairn_models::interface::OfferQuery;
    use cairn_models::subscription::testing::TempHomes;

    let recorder = Arc::new(Recorder::default());
    let mut orch = super::models::testing::bare_orchestrator().await;
    orch.models_runtime = ModelRuntime {
        complete: Arc::new(RecordingComplete(recorder.clone())),
        claude: Arc::new(RecordingClaude(recorder.clone())),
        codex: Arc::new(RecordingCodex(recorder.clone())),
        agy: Arc::new(RecordingAgy(recorder.clone())),
        host: Arc::new(InertHost),
        ..orch.models_runtime.clone()
    };
    let homes = TempHomes::new(orch.config_dir.join("claude-profiles"));
    orch.subscriptions = Arc::new(homes.clone());
    orch.update_settings(crate::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string()]),
        ..Default::default()
    })
    .unwrap();
    let profile = orch
        .add_account(
            ApiProvider::Anthropic,
            "Max".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    homes.sign_in(&profile.id);
    let decision = DecisionNode::port_choice(
        "Does the issue mention a database?",
        &["yes".to_string(), "no".to_string()],
        None,
    );

    let refused = orch.decide(None, &decision, "{}".into()).await.unwrap_err();
    assert!(
        matches!(refused, DecisionFailure::Unanswerable(_)),
        "no offer is a configuration gap, not a failed call: {refused:?}"
    );
    assert!(
        recorder.calls.lock().unwrap().is_empty(),
        "a signed-in subscription is not a decision offer; nothing launches"
    );

    let jev = orch
        .add_custom_provider(
            "TypeSafe".into(),
            ProviderAuth::custom_endpoint(
                "https://ai-gateway.vercel.sh/v1",
                CustomProtocol::Decisions,
                Some("gateway-key"),
                &[],
                CustomModelPolicy::Explicit {
                    ids: vec!["typesafe-ai/jev".into()],
                },
                CustomSampling::default(),
                1,
            )
            .unwrap(),
            None,
        )
        .unwrap();
    let jev_key = cairn_models::types::catalog::custom_key(&jev.id);
    orch.refresh_provider_model_catalog_blocking(&jev_key);

    let offer = orch.node_decision_offer(None, &decision).unwrap();
    assert_eq!(
        (
            offer.provider.as_str(),
            offer.model.as_str(),
            offer.measured_by()
        ),
        (
            jev_key.as_str(),
            "typesafe-ai/jev",
            Some(MeasuredBy::Native)
        )
    );
    let failed = orch.decide(None, &decision, "{}".into()).await.unwrap_err();
    assert!(
        matches!(failed, DecisionFailure::Failed(_)),
        "a provider call that fails is a failure, not a missing offer: {failed:?}"
    );
    let failed = failed.to_string();
    assert!(failed.contains("recorded, not sent"), "{failed}");
    assert_eq!(
        recorder.sent.lock().unwrap().last().map(|sent| sent.wire),
        Some(offer.served.wire),
        "the Decisions POST rides the wire the offer declares"
    );
    assert_eq!(
        *recorder.calls.lock().unwrap(),
        [format!("complete:decisions:{jev_key}:whole")],
        "one whole POST on the Decisions wire"
    );

    let spark = orch
        .add_custom_provider(
            "Spark".into(),
            ProviderAuth::custom_endpoint(
                "http://10.10.10.83:8000",
                CustomProtocol::OpenAiChatCompletions,
                None,
                &[],
                CustomModelPolicy::Explicit {
                    ids: vec!["gemma4-26b".into()],
                },
                CustomSampling::default(),
                4_096,
            )
            .unwrap(),
            None,
        )
        .unwrap();
    let spark_key = cairn_models::types::catalog::custom_key(&spark.id);
    orch.refresh_provider_model_catalog_blocking(&spark_key);
    // Selection alone: admitting a logprobs offer also probes it, which this
    // recording completer refuses. The probe is covered in `decide.rs`.
    let offer = orch
        .catalog(&ModelScope::default())
        .unwrap()
        .offer_for(OfferQuery {
            requested: Some("gemma4-26b"),
            ..OfferQuery::new(VerbKind::Decide)
        })
        .unwrap();
    assert_eq!(
        (offer.provider.as_str(), offer.measured_by()),
        (spark_key.as_str(), Some(MeasuredBy::Logprobs))
    );
    // Admission probes it, and the probe rides the wire the offer declares.
    let pinned = DecisionNode {
        models: Some(vec![cairn_config::allotment::AllotmentEntry::parse(
            &format!("{spark_key}/gemma4-26b"),
        )
        .unwrap()]),
        ..decision.clone()
    };
    assert!(
        orch.node_decision_offer(None, &pinned).is_err(),
        "the recorder refuses the probe"
    );
    assert_eq!(
        recorder.sent.lock().unwrap().last().map(|sent| sent.wire),
        Some(offer.served.wire),
        "the logprobs probe rides the wire the offer declares"
    );
    assert_eq!(
        orch.node_decision_offer(None, &decision)
            .unwrap()
            .measured_by(),
        Some(MeasuredBy::Native),
        "unset prefers a native offer over a logprobs one"
    );
    assert_eq!(session_rows(&orch).await, 0);

    recorder.release();
}

/// The Claude CLI as it behaved in cairn/4978, scripted by session id. The
/// first launch under an id creates the conversation and then reports an
/// `init` without Cairn's tools; every later fresh start under that id is
/// refused on stderr; an id it has never seen launches cleanly.
#[derive(Default)]
struct ScriptedClaude {
    created: Mutex<std::collections::HashSet<String>>,
    /// The id each launch handed the CLI as `--session-id`, in order.
    launched_ids: Mutex<Vec<String>>,
}

impl SessionProvider for ScriptedClaude {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<LaunchedSession, SessionError> {
        let id = spec.start.session_id().to_string();
        self.launched_ids.lock().unwrap().push(id.clone());
        let first_launch_of_id = self.created.lock().unwrap().insert(id.clone());
        let refused = !first_launch_of_id;
        let rejected_at_init = first_launch_of_id && id.ends_with("-rejected");
        let (stdout, stderr): (Vec<u8>, Option<String>) = if refused {
            (
                Vec::new(),
                Some(format!("Error: Session ID {id} is already in use.\n")),
            )
        } else if rejected_at_init {
            (
                format!(
                    "{}\n",
                    json!({"type": "system", "subtype": "init", "session_id": id, "tools": []})
                )
                .into_bytes(),
                None,
            )
        } else {
            let tools = cairn_session::agent_process::toolkits::CORE_VERBS;
            let mut out = format!(
                "{}\n",
                json!({"type": "system", "subtype": "init", "session_id": id, "tools": tools})
            )
            .into_bytes();
            out.extend(claude_one_shot_output(&spec));
            (out, None)
        };
        Ok(LaunchedSession {
            control: Box::new(RecordingControl {
                recorder: Arc::new(Recorder::default()),
                provider: "claude",
            }),
            events: SessionEvents::ClaudeStream {
                stdout: Box::new(std::io::Cursor::new(stdout)),
                stderr: stderr.map(|text| {
                    Box::new(std::io::Cursor::new(text.into_bytes()))
                        as Box<dyn std::io::BufRead + Send>
                }),
            },
            process: Arc::new(Mutex::new(None)),
            facts: facts(&spec, "claude", &id, host),
        })
    }
}

/// `(status, exit_reason, error_message)` once the run leaves `starting`/`live`.
async fn settled_run(
    orch: &Orchestrator,
    run_id: &str,
) -> (String, Option<String>, Option<String>) {
    let deadline = Instant::now() + WAIT;
    loop {
        let run = run_id.to_string();
        let row = orch
            .db
            .local
            .read(move |conn| {
                let run = run.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT status, exit_reason, error_message FROM runs WHERE id = ?1",
                            (run.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.expect("the run row");
                    Ok((
                        row.get::<String>(0)?,
                        row.get::<Option<String>>(1)?,
                        row.get::<Option<String>>(2)?,
                    ))
                })
            })
            .await
            .unwrap();
        if row.0 != "starting" && row.0 != "live" {
            return row;
        }
        assert!(
            Instant::now() < deadline,
            "run {run_id} never settled after its process exited: {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn launch_claude(orch: &Orchestrator, run_id: &str, session_id: &str) {
    seed_run(orch, run_id, session_id).await;
    let (launch_orch, launch_config) = (orch.clone(), config(run_id, session_id, "sonnet", false));
    tokio::task::spawn_blocking(move || {
        launch::start_session(
            &launch_orch,
            "claude",
            backend_for_name(Some("claude")).as_ref(),
            launch_config,
        )
    })
    .await
    .unwrap()
    .unwrap_or_else(|error| panic!("{run_id} did not launch: {error}"));
}

/// cairn/4978, the provider half. A launch rejected at `init` records why on
/// its run; a relaunch the CLI refuses because the id is taken settles on its
/// own run, promptly and typed, rather than waiting for the reaper; and a
/// fresh id launches and confirms its handle.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_claude_start_settles_on_its_own_run() {
    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    let claude = Arc::new(ScriptedClaude::default());
    orch.models_runtime.claude = claude.clone();
    orch.db
        .local
        .execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws-4978', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-4978', 'ws-4978', 'Project', 'p4978', '/tmp/p4978', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job-4978', 'proj-4978', 'running', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-a-rejected', 'job-4978', 'claude', 'open', 24, 1, 1),
                      ('sess-b', 'job-4978', 'claude', 'open', 25, 1, 1);",
        )
        .await
        .unwrap();

    // The first launch: the CLI creates the conversation, then its `init`
    // lacks Cairn's tools and the host rejects it.
    launch_claude(&orch, "run-1", "sess-a-rejected").await;
    let (status, exit_reason, error) = settled_run(&orch, "run-1").await;
    assert_eq!(status, "crashed");
    assert_eq!(exit_reason.as_deref(), Some("session_start_rejected"));
    assert!(error.is_some_and(|error| !error.is_empty()));

    // A retry under the same id: the CLI refuses on stderr and exits with no
    // output. Before cairn/4978 this run stayed `live` until the reaper.
    launch_claude(&orch, "run-2", "sess-a-rejected").await;
    let (status, exit_reason, error) = settled_run(&orch, "run-2").await;
    assert_eq!(status, "crashed");
    assert_eq!(exit_reason.as_deref(), Some("session_id_in_use"));
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("earlier, unconfirmed launch")),
        "{error:?}"
    );

    // A fresh id launches and confirms its handle.
    launch_claude(&orch, "run-3", "sess-b").await;
    let (status, exit_reason, _) = settled_run(&orch, "run-3").await;
    assert_eq!(status, "exited");
    assert_eq!(exit_reason, None);
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT backend_id FROM sessions WHERE id = 'sess-b'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("sess-b")
    );
    assert_eq!(
        *claude.launched_ids.lock().unwrap(),
        ["sess-a-rejected", "sess-a-rejected", "sess-b"]
    );
}

/// A package download held at its start until opened, then serving `bytes`.
struct GatedDownload {
    bytes: Vec<u8>,
    /// `(open, downloads begun)`.
    state: Mutex<(bool, usize)>,
    changed: Condvar,
}

impl GatedDownload {
    fn new(bytes: Vec<u8>, open: bool) -> Arc<Self> {
        Arc::new(Self {
            bytes,
            state: Mutex::new((open, 0)),
            changed: Condvar::new(),
        })
    }

    fn open(&self) {
        self.state.lock().unwrap().0 = true;
        self.changed.notify_all();
    }

    fn begun(&self) -> usize {
        self.state.lock().unwrap().1
    }

    fn wait_for_a_download(&self) {
        let state = self.state.lock().unwrap();
        let (_state, timeout) = self
            .changed
            .wait_timeout_while(state, WAIT, |(_, begun)| *begun == 0)
            .unwrap();
        assert!(!timeout.timed_out(), "the install never began its download");
    }
}

impl cairn_models::managed::Fetch for GatedDownload {
    fn download(
        &self,
        _url: &str,
        dest: &std::path::Path,
        _max_bytes: u64,
        _stop: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<(), cairn_models::managed::FetchError> {
        {
            let mut state = self.state.lock().unwrap();
            state.1 += 1;
            self.changed.notify_all();
            let _open = self.changed.wait_while(state, |(open, _)| !*open).unwrap();
        }
        std::fs::write(dest, &self.bytes)
            .map_err(|error| cairn_models::managed::FetchError::refused(error.to_string()))
    }
}

/// A host whose `cli` is a real managed install (the engine Cairn ships,
/// downloading through a test [`cairn_models::managed::Fetch`]), and
/// otherwise inert.
struct InstallingHost {
    cli: Cli,
    tool: Arc<cairn_models::managed::ManagedTool>,
}

impl SessionHost for InstallingHost {
    fn name(&self) -> &str {
        "coverage-host"
    }
    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        self.resolve_cli_waiting(cli, &mut |_| {}, &|| true)
    }
    fn resolve_cli_waiting(
        &self,
        cli: Cli,
        on_wait: &mut dyn FnMut(cairn_models::managed::InstallProgress),
        still_wanted: &dyn Fn() -> bool,
    ) -> Result<String, SessionError> {
        if cli != self.cli {
            return InertHost.resolve_cli(cli);
        }
        self.tool
            .resolve_waiting(on_wait, still_wanted)
            .map(|resolved| resolved.path.to_string_lossy().into_owned())
            .map_err(|error| {
                if error.is_cancelled() {
                    SessionError::Setup(error.to_string())
                } else {
                    SessionError::CliInstallFailed(error.to_string())
                }
            })
    }
    fn spawn(
        &self,
        config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        InertHost.spawn(config)
    }
    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        InertHost.place_file(dir, name, contents)
    }
    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        InertHost.prepare_codex_home(models)
    }
}

/// A managed `spec` under `dir` whose pin names `pinned` and whose downloads
/// go through `fetch`, with no published pin to follow.
fn managed_tool(
    spec: &'static cairn_models::managed::ToolSpec,
    dir: &std::path::Path,
    pinned: &[u8],
    fetch: Arc<GatedDownload>,
) -> Arc<cairn_models::managed::ManagedTool> {
    use cairn_models::managed::{testing, ManagedTool, RefusingSource};
    Arc::new(
        ManagedTool::new(
            spec,
            dir.join("tools").join(spec.name),
            dir.join("bin"),
            Arc::new(RefusingSource),
            fetch,
        )
        .with_target(Some(
            (spec.host_target)().unwrap_or(spec.supported_targets[0]),
        ))
        .with_embedded_pin(testing::pin_for(spec, "9.1.0", pinned))
        .with_backoff(vec![Duration::ZERO]),
    )
}

/// How many of `run_id`'s events of `event_type` contain `needle`.
async fn events_like(orch: &Orchestrator, run_id: &str, event_type: &str, needle: &str) -> i64 {
    let (run, kind, like) = (
        run_id.to_string(),
        event_type.to_string(),
        format!("%{needle}%"),
    );
    orch.db
        .local
        .read(move |conn| {
            let (run, kind, like) = (run.clone(), kind.clone(), like.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM events WHERE run_id = ?1 AND event_type = ?2 AND data LIKE ?3",
                        (run.as_str(), kind.as_str(), like.as_str()),
                    )
                    .await?;
                Ok(rows.next().await?.expect("a count").get::<i64>(0)?)
            })
        })
        .await
        .unwrap()
}

async fn wait_for_events(orch: &Orchestrator, run_id: &str, event_type: &str, needle: &str) {
    let deadline = Instant::now() + WAIT;
    while events_like(orch, run_id, event_type, needle).await == 0 {
        assert!(
            Instant::now() < deadline,
            "{run_id} never recorded a {event_type} event containing {needle:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn seed_claude_session(orch: &Orchestrator, session_id: &str) {
    orch.db
        .local
        .execute_script(format!(
            "INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws-5106', 'Workspace', 1, 1);
             INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-5106', 'ws-5106', 'Project', 'p5106', '/tmp/p5106', 1, 1);
             INSERT OR IGNORE INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job-5106', 'proj-5106', 'running', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('{session_id}', 'job-5106', 'claude', 'open', 1, 1, 1);"
        ))
        .await
        .unwrap();
}

/// cairn/5106, section 1a. A Claude launch issued while the operator's
/// install of the pinned CLI is still downloading waits on that install, tells its
/// transcript so once, starts when the install lands, and completes its
/// turn: no failed turn, no second download.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn claude_launch_during_first_install_completes_its_turn() {
    use cairn_models::managed::{claude::CLAUDE, testing};
    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    orch.models_runtime.claude = Arc::new(ScriptedClaude::default());
    let dir = tempfile::tempdir().unwrap();
    let package = testing::package_for(&CLAUDE, "9.1.0", "echo '9.1.0 (Claude Code)'");
    let gate = GatedDownload::new(package.clone(), false);
    let tool = managed_tool(&CLAUDE, dir.path(), &package, gate.clone());
    orch.models_runtime.host = Arc::new(InstallingHost {
        cli: Cli::Claude,
        tool: tool.clone(),
    });
    seed_claude_session(&orch, "sess-install").await;

    // The install the operator started, held mid-download.
    let installer = std::thread::spawn({
        let tool = tool.clone();
        move || tool.ensure()
    });
    gate.wait_for_a_download();

    let launch = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { launch_claude(&orch, "run-install", "sess-install").await }
    });
    wait_for_events(
        &orch,
        "run-install",
        "system:message",
        "managed_cli_install_wait",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!launch.is_finished(), "the launch waits on the install");

    gate.open();
    launch.await.unwrap();
    let installed = installer.join().unwrap().expect("the install lands");
    assert_eq!(installed.version, "9.1.0");
    let (status, exit_reason, error) = settled_run(&orch, "run-install").await;
    assert_eq!(
        (status.as_str(), exit_reason, error),
        ("exited", None, None),
        "the turn completes"
    );
    assert_eq!(
        events_like(
            &orch,
            "run-install",
            "system:message",
            "managed_cli_install_wait"
        )
        .await,
        1,
        "told once"
    );
    assert_eq!(
        events_like(&orch, "run-install", "system:error", "").await,
        0
    );
    assert_eq!(gate.begun(), 1, "one install, not two");
}

/// The Codex twin, through the same launch helper both backends resolve
/// their CLI with: the wait is told once and the launch resolves the release
/// the install lands.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn codex_launch_during_first_install_waits_then_resolves() {
    use cairn_models::managed::{codex::CODEX, testing};
    let recorder = Arc::new(Recorder::default());
    let (orch, _) = orchestrator(&recorder).await;
    let dir = tempfile::tempdir().unwrap();
    let package = testing::package_for(&CODEX, "9.1.0", "echo 'codex-cli 9.1.0'");
    let gate = GatedDownload::new(package.clone(), false);
    let tool = managed_tool(&CODEX, dir.path(), &package, gate.clone());
    let host: Arc<dyn SessionHost> = Arc::new(InstallingHost {
        cli: Cli::Codex,
        tool: tool.clone(),
    });
    seed_run(&orch, "run-codex-install", "sess-codex-install").await;

    let installer = std::thread::spawn({
        let tool = tool.clone();
        move || tool.ensure()
    });
    gate.wait_for_a_download();
    let resolve = tokio::task::spawn_blocking({
        let (orch, host) = (orch.clone(), host.clone());
        move || {
            super::models::resolve_managed_cli(
                &orch,
                host.as_ref(),
                Cli::Codex,
                "run-codex-install",
                Some("sess-codex-install"),
            )
        }
    });
    wait_for_events(
        &orch,
        "run-codex-install",
        "system:message",
        "managed_cli_install_wait",
    )
    .await;
    assert!(!resolve.is_finished(), "the launch waits on the install");

    gate.open();
    let path = resolve.await.unwrap().expect("the launch resolves");
    assert_eq!(
        path,
        installer.join().unwrap().unwrap().path.to_string_lossy()
    );
    assert!(path.ends_with("/bin/codex"), "{path}");
    assert_eq!(
        events_like(
            &orch,
            "run-codex-install",
            "system:message",
            "managed_cli_install_wait"
        )
        .await,
        1
    );
    assert_eq!(
        events_like(&orch, "run-codex-install", "system:error", "").await,
        0
    );
}

/// A launch never installs: with nothing on disk it is refused as not
/// installed and downloads nothing. After the operator's install is refused
/// for a download that does not match the pin, every launch is refused at
/// once with that typed refusal, without downloading again.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn claude_launch_never_installs_and_refuses_typed_after_a_digest_mismatch() {
    use cairn_models::managed::{claude::CLAUDE, testing};
    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    orch.models_runtime.claude = Arc::new(ScriptedClaude::default());
    let dir = tempfile::tempdir().unwrap();
    let pinned = testing::package_for(&CLAUDE, "9.1.0", "echo '9.1.0 (Claude Code)'");
    let tampered = testing::package_for(&CLAUDE, "9.1.0", "echo '6.6.6 (Claude Code)'");
    let gate = GatedDownload::new(tampered, true);
    let tool = managed_tool(&CLAUDE, dir.path(), &pinned, gate.clone());
    orch.models_runtime.host = Arc::new(InstallingHost {
        cli: Cli::Claude,
        tool: tool.clone(),
    });
    let launch = |run_id: &'static str, session_id: &'static str| {
        let orch = orch.clone();
        async move {
            seed_claude_session(&orch, session_id).await;
            seed_run(&orch, run_id, session_id).await;
            let launch_config = config(run_id, session_id, "sonnet", false);
            tokio::task::spawn_blocking(move || {
                launch::start_session(
                    &orch,
                    "claude",
                    backend_for_name(Some("claude")).as_ref(),
                    launch_config,
                )
            })
            .await
            .unwrap()
        }
    };

    let refused = launch("run-none", "sess-none")
        .await
        .expect_err("nothing installed refuses the launch");
    assert!(
        refused.contains("Claude Code is not installed"),
        "{refused}"
    );
    assert_eq!(gate.begun(), 0, "a launch never downloads");
    assert!(tool.installed().is_none());

    tool.ensure().expect_err("the tampered download is refused");
    assert_eq!(gate.begun(), 1);
    for (run_id, session_id) in [("run-bad-1", "sess-bad-1"), ("run-bad-2", "sess-bad-2")] {
        let refused = launch(run_id, session_id)
            .await
            .expect_err("a refused install refuses the launch");
        assert!(refused.contains("checksum"), "{refused}");
    }
    assert_eq!(gate.begun(), 1, "no launch downloaded again");
}

/// A launch stopped while it waits on the first install never reaches the
/// provider: it detaches from the wait at once, and when the install lands
/// nothing is spawned and no prompt is sent. The install itself goes on.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_stopped_while_its_cli_installs_never_spawns() {
    use cairn_models::managed::{claude::CLAUDE, testing};
    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    let claude = Arc::new(ScriptedClaude::default());
    orch.models_runtime.claude = claude.clone();
    let dir = tempfile::tempdir().unwrap();
    let package = testing::package_for(&CLAUDE, "9.1.0", "echo '9.1.0 (Claude Code)'");
    let gate = GatedDownload::new(package.clone(), false);
    let tool = managed_tool(&CLAUDE, dir.path(), &package, gate.clone());
    orch.models_runtime.host = Arc::new(InstallingHost {
        cli: Cli::Claude,
        tool: tool.clone(),
    });
    seed_claude_session(&orch, "sess-stop").await;
    seed_run(&orch, "run-stop", "sess-stop").await;

    let installer = std::thread::spawn({
        let tool = tool.clone();
        move || tool.ensure()
    });
    gate.wait_for_a_download();
    let launch = tokio::task::spawn_blocking({
        let (orch, config) = (
            orch.clone(),
            config("run-stop", "sess-stop", "sonnet", false),
        );
        move || {
            launch::start_session(
                &orch,
                "claude",
                backend_for_name(Some("claude")).as_ref(),
                config,
            )
        }
    });
    wait_for_events(
        &orch,
        "run-stop",
        "system:message",
        "managed_cli_install_wait",
    )
    .await;

    // What an operator Stop leaves on a run that has no process yet.
    orch.db
        .local
        .execute(
            "UPDATE runs SET status = 'exited' WHERE id = 'run-stop'",
            (),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), launch)
        .await
        .expect("the stopped launch stops waiting")
        .unwrap()
        .expect_err("a stopped launch does not start");
    assert!(claude.launched_ids.lock().unwrap().is_empty());

    gate.open();
    assert_eq!(installer.join().unwrap().unwrap().version, "9.1.0");
    assert!(
        claude.launched_ids.lock().unwrap().is_empty(),
        "nothing was spawned once the install landed"
    );
    assert_eq!(
        events_like(&orch, "run-stop", "system:error", "").await,
        0,
        "a stop is not reported as a failed install"
    );
}

/// A spawned Claude CLI as the production [`ClaudeCli`] provider drives it:
/// its stdin is recorded byte for byte, its stdout stays open until the host
/// drops its sender, and it is alive until killed.
///
/// [`ClaudeCli`]: cairn_models::session::claude::ClaudeCli
struct PipedClaude {
    stdin: Option<Box<dyn std::io::Write + Send>>,
    stdout: Option<Receiver<Vec<u8>>>,
    killed: Arc<std::sync::atomic::AtomicBool>,
}

impl cairn_platform::services::process::ChildProcess for PipedClaude {
    fn id(&self) -> u32 {
        0
    }
    fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        let rx = self.stdout.take()?;
        Some(Box::new(std::io::BufReader::new(HeldOutput { rx })))
    }
    fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
        self.stdin.take()
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        use std::os::unix::process::ExitStatusExt;
        Ok(self
            .killed
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| std::process::ExitStatus::from_raw(9)))
    }
    fn kill(&mut self) -> std::io::Result<()> {
        self.killed.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

struct RecordedStdin(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for RecordedStdin {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// One process the host spawned: its arguments, what reached its stdin, and
/// whether it was killed.
struct Spawned {
    args: Vec<String>,
    stdin: Arc<Mutex<Vec<u8>>>,
    killed: Arc<std::sync::atomic::AtomicBool>,
}

impl Spawned {
    fn flag(&self, flag: &str) -> Option<&str> {
        let at = self.args.iter().position(|arg| arg == flag)?;
        self.args.get(at + 1).map(String::as_str)
    }

    /// The text of every stream-json line written to stdin, in order.
    fn inputs(&self) -> Vec<String> {
        let bytes = self.stdin.lock().unwrap().clone();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| {
                let message: Value = serde_json::from_str(line).unwrap();
                assert_eq!(message["type"], "user", "{line}");
                match &message["message"]["content"] {
                    Value::String(text) => text.clone(),
                    Value::Array(blocks) => blocks
                        .iter()
                        .filter_map(|block| block["text"].as_str())
                        .collect(),
                    other => panic!("unexpected content {other}"),
                }
            })
            .collect()
    }
}

/// A host on which the production Claude provider spawns [`PipedClaude`]s.
#[derive(Default)]
struct PipedHost {
    spawned: Mutex<Vec<Spawned>>,
    outputs: Mutex<Vec<Sender<Vec<u8>>>>,
}

impl PipedHost {
    fn count(&self) -> usize {
        self.spawned.lock().unwrap().len()
    }
    fn get<T>(&self, index: usize, read: impl FnOnce(&Spawned) -> T) -> T {
        read(&self.spawned.lock().unwrap()[index])
    }
}

impl SessionHost for PipedHost {
    fn name(&self) -> &str {
        "coverage-host"
    }
    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        InertHost.resolve_cli(cli)
    }
    fn spawn(
        &self,
        config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        let stdin = Arc::new(Mutex::new(Vec::new()));
        let killed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, rx) = unbounded();
        self.outputs.lock().unwrap().push(tx);
        self.spawned.lock().unwrap().push(Spawned {
            args: config.args,
            stdin: stdin.clone(),
            killed: killed.clone(),
        });
        Ok(Box::new(PipedClaude {
            stdin: Some(Box::new(RecordedStdin(stdin))),
            stdout: Some(rx),
            killed,
        }))
    }
    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        InertHost.place_file(dir, name, contents)
    }
    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        InertHost.prepare_codex_home(models)
    }
}

/// An installed replacement whose continuation is a held Claude rewind for
/// `held_run`, with `launched_run` (the run that actually starts) seeded
/// `starting` on the successor session and turn.
async fn installed_held_replacement(
    orch: &Orchestrator,
    tag: &str,
    held_run: &str,
    launched_run: &str,
    fallback_seed: &str,
) -> cairn_models::interface::rewind::NativeRewind {
    let rewind: cairn_models::interface::rewind::NativeRewind = serde_json::from_value(json!({
        "provider": "claude",
        "conversationId": format!("conversation-{tag}"),
        "resumeAt": format!("assistant-{tag}"),
    }))
    .unwrap();
    let continuation = serde_json::to_string(
        &crate::execution::jobs::replacement::ReplacementContinuation::Held {
            run_id: held_run.to_string(),
            rewind: rewind.clone(),
            fallback_seed: fallback_seed.to_string(),
        },
    )
    .unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws-held', 'Workspace', 1, 1);
             INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-held', 'ws-held', 'Project', 'pheld', '/tmp/pheld', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job-{tag}', 'proj-held', 'running', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-{tag}', 'job-{tag}', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs(id, job_id, status, session_id, created_at, updated_at)
               VALUES ('{launched_run}', 'job-{tag}', 'starting', 'sess-{tag}', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES ('turn-{tag}', 'sess-{tag}', '{launched_run}', 'job-{tag}', 1, 'pending', 1, 1);
             INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                 expected_history_revision, send_generation, target_delivery_id, target_revision,
                 captured_turn_id, old_session_id, replacement_payload, cut_event_id,
                 cut_item_ordinal, continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at)
               VALUES ('op-{tag}', 'job-{tag}', 'op-{tag}', '{{}}', 0, 0, 'delivery', 0,
                 'old-turn-{tag}', 'old-sess-{tag}',
                 '{{\"text\":\"CORRECTED-{tag}\",\"generated\":\"\",\"attachmentUris\":[]}}', 'cut', 0,
                 '{continuation}', 'installed', 'sess-{tag}', 'turn-{tag}', '{held_run}',
                 'event-{tag}', 1, 1);"
        ))
        .await
        .unwrap();
    rewind
}

/// Start `run` through the production launch door and Claude backend.
async fn start_claude_run(orch: &Orchestrator, run: &str, session: &str, first_input: &str) {
    let mut launch_config = config(run, session, "sonnet", false);
    launch_config.prompt = first_input.to_string();
    launch_config.message_content = MessageContent::text(first_input);
    let launch_orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        launch::start_session(
            &launch_orch,
            "claude",
            backend_for_name(Some("claude")).as_ref(),
            launch_config,
        )
    })
    .await
    .unwrap()
    .unwrap_or_else(|error| panic!("{run} did not start: {error}"));
}

/// A held Claude replacement through the production adapter and the real
/// Claude CLI provider, with only the spawned process faked. The process
/// opened with `--resume S --resume-session-at U` is given nothing until the
/// successor's actual start adopts it and writes the corrected message as
/// its one first input, with no seed and no second process. A successor whose
/// held process is gone (a restart) opens one fresh conversation whose one
/// first input is the recorded seed then the correction. A launch of the turn
/// on another run (the held run never started) opens one fresh conversation
/// with the funnel's seeded message, delivered once and never into the held
/// rewound process.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_held_claude_replacement_delivers_its_correction_once_through_the_actual_start() {
    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    let host = Arc::new(PipedHost::default());
    orch.models_runtime.claude = Arc::new(cairn_models::session::claude::ClaudeCli);
    orch.models_runtime.host = host.clone();

    let open_held = |job: &str, operation: &str, run: &str, rewind| {
        let open = crate::backends::claude::ClaudeOpenConfig {
            run_id: run.to_string(),
            working_dir: "/tmp".to_string(),
            session_start: SessionStart::Rewind {
                session_id: format!("old-sess-{job}"),
                rewind,
            },
            model: Some(Model::new("sonnet")),
            reasoning_effort: None,
            max_thinking_tokens: None,
            permissions: AgentPermissions::new(Fence::Allow),
            output_schema: None,
            mcp: config(run, "unused", "sonnet", false).mcp,
            mcp_bearer: config(run, "unused", "sonnet", false).mcp_bearer,
            identity: Some(identity()),
            one_shot_prompt: None,
            prompt_profile: Default::default(),
            system_prompt_content: None,
            system_prompt_dynamic_tail: None,
            project_instructions: None,
        };
        let key = crate::backends::claude_held::HeldKey {
            operation_id: operation.to_string(),
            job_id: job.to_string(),
            run_id: run.to_string(),
        };
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let segments = open.prompt_segments();
            crate::backends::claude_held::open(&orch, key, open, segments)
        })
    };

    // Adoption: the held rewound process takes the correction as its first
    // and only input.
    let rewind = installed_held_replacement(
        &orch,
        "adopt",
        "run-adopt",
        "run-adopt",
        "SAFE-PREFIX-ADOPT",
    )
    .await;
    open_held("job-adopt", "op-adopt", "run-adopt", rewind)
        .await
        .unwrap()
        .expect("the held process opens");
    assert_eq!(host.count(), 1);
    host.get(0, |held| {
        assert_eq!(held.flag("--resume"), Some("conversation-adopt"));
        assert_eq!(held.flag("--resume-session-at"), Some("assistant-adopt"));
        assert!(held.inputs().is_empty(), "held without input");
    });
    let corrected = "<system-reminder>\nEFFECTS\n</system-reminder>\n\nCORRECTED-ADOPT";
    start_claude_run(&orch, "run-adopt", "sess-adopt", corrected).await;
    assert_eq!(host.count(), 1, "adopted, not a second process");
    host.get(0, |held| {
        assert_eq!(held.inputs(), [corrected], "the correction, once, unseeded");
        assert!(!held.killed.load(std::sync::atomic::Ordering::SeqCst));
    });
    assert_eq!(
        events_like(&orch, "run-adopt", "system:session_boundary", "").await,
        1
    );
    assert_eq!(events_like(&orch, "run-adopt", "user:seed", "").await, 0);

    // Missing held process: one fresh conversation from the recorded seed.
    installed_held_replacement(&orch, "lost", "run-lost", "run-lost", "SAFE-PREFIX-LOST").await;
    start_claude_run(&orch, "run-lost", "sess-lost", "CORRECTED-LOST").await;
    assert_eq!(host.count(), 2);
    host.get(1, |fresh| {
        assert_eq!(fresh.flag("--session-id"), Some("sess-lost"));
        assert_eq!(fresh.flag("--resume"), None);
        assert_eq!(fresh.flag("--resume-session-at"), None);
        assert_eq!(fresh.inputs(), ["SAFE-PREFIX-LOST\n\nCORRECTED-LOST"]);
    });
    assert_eq!(
        events_like(&orch, "run-lost", "user:seed", "SAFE-PREFIX-LOST").await,
        1
    );
    assert_eq!(
        events_like(&orch, "run-lost", "system:session_boundary", "").await,
        1
    );

    // The held run never started: the funnel's own selection puts the turn on
    // another run, seeded, and retires exactly the unused hold (process and
    // bearer) without writing to it. Another job's hold, the new run's bearer,
    // and a later hold on the same job are untouched.
    let rewind = installed_held_replacement(
        &orch,
        "other",
        "run-other-held",
        "run-other",
        "SAFE-PREFIX-OTHER",
    )
    .await;
    open_held("job-other", "op-other", "run-other-held", rewind.clone())
        .await
        .unwrap()
        .expect("the held process opens");
    open_held(
        "job-unrelated",
        "op-unrelated",
        "run-unrelated",
        rewind.clone(),
    )
    .await
    .unwrap()
    .expect("another job's held process opens");
    assert_eq!(host.count(), 4);
    let launch = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::execution::jobs::replacement::launch_for_turn(
                &orch,
                &orch.db.local,
                "turn-other",
            )
        })
        .await
        .unwrap()
        .unwrap()
        .expect("the installed turn's replacement")
    };
    assert_eq!(launch.run_id, None, "the prepared run is not adoptable");
    host.get(2, |held| {
        assert!(held.killed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(held.inputs().is_empty(), "retired without input");
    });
    assert!(orch.run_bearers.run_is_revoked("run-other-held"));
    host.get(3, |unrelated| {
        assert!(!unrelated.killed.load(std::sync::atomic::Ordering::SeqCst))
    });
    assert!(!orch.run_bearers.run_is_revoked("run-unrelated"));

    let (start, seed) = launch
        .continuation
        .clone()
        .launch_start("sess-other", false);
    assert_eq!(
        start,
        SessionStart::New {
            session_id: "sess-other".to_string()
        }
    );
    let seeded = crate::execution::jobs::lifecycle::apply_reseed_seed(
        launch.message.clone(),
        Some(&crate::execution::jobs::lifecycle::ReseedOutcome {
            new_session_id: "sess-other".to_string(),
            seed_content: seed.expect("a launch on another run is seeded"),
        }),
    );
    start_claude_run(&orch, "run-other", "sess-other", &seeded).await;
    assert_eq!(host.count(), 5, "one fresh process, no fork");
    host.get(4, |fresh| {
        assert_eq!(fresh.flag("--session-id"), Some("sess-other"));
        assert_eq!(fresh.flag("--resume"), None);
        assert_eq!(fresh.inputs(), ["SAFE-PREFIX-OTHER\n\nCORRECTED-other"]);
    });
    assert_eq!(events_like(&orch, "run-other", "user:seed", "").await, 0);
    assert!(!orch.run_bearers.run_is_revoked("run-other"));

    open_held("job-other", "op-other-next", "run-other-next", rewind)
        .await
        .unwrap()
        .expect("a later hold on the job is accepted");
    assert_eq!(host.count(), 6);
    host.get(5, |next| {
        assert!(!next.killed.load(std::sync::atomic::Ordering::SeqCst))
    });
    // An operator Stop of the prepared run before any launch: the run ends
    // `exited` with no process, and the process held for it is retired with
    // its bearer. Other holds and their bearers are untouched.
    let rewind =
        installed_held_replacement(&orch, "stop", "run-stop", "run-stop", "SAFE-PREFIX-STOP").await;
    open_held("job-stop", "op-stop", "run-stop", rewind.clone())
        .await
        .unwrap()
        .expect("the held process opens");
    assert_eq!(host.count(), 7);
    {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::operator_stop_job(
                &orch,
                "job-stop",
                crate::orchestrator::lifecycle::StopOrigin::StopButton,
            )
        })
        .await
        .unwrap()
        .expect("the job stops");
    }
    assert_eq!(settled_run(&orch, "run-stop").await.0, "exited");
    host.get(6, |held| {
        assert!(held.killed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(held.inputs().is_empty(), "retired without input");
    });
    assert!(orch.run_bearers.run_is_revoked("run-stop"));
    for untouched in [3, 5] {
        host.get(untouched, |held| {
            assert!(!held.killed.load(std::sync::atomic::Ordering::SeqCst))
        });
    }
    assert!(!orch.run_bearers.run_is_revoked("run-unrelated"));
    assert!(!orch.run_bearers.run_is_revoked("run-other-next"));
    open_held("job-stop", "op-stop-next", "run-stop-next", rewind)
        .await
        .unwrap()
        .expect("a later hold on the stopped job is accepted");
    assert_eq!(host.count(), 8);
    crate::backends::claude_held::discard(&orch, "job-stop", "op-stop-next");
    crate::backends::claude_held::discard(&orch, "job-other", "op-other-next");
    crate::backends::claude_held::discard(&orch, "job-unrelated", "op-unrelated");

    host.outputs.lock().unwrap().clear();
    recorder.release();
}

/// A System One deployment that builds segments: each segment is answered
/// with the next id, each decision with a reply whose prompt was mostly read
/// from the cache.
#[derive(Default)]
struct SystemOneServer {
    sent: Mutex<Vec<(&'static str, String, Value)>>,
}

impl Complete for SystemOneServer {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let (family, url) = match call.wire {
            CompletionWire::SystemOne(endpoint) | CompletionWire::Segments(endpoint) => {
                (call.wire.family(), endpoint.url.clone())
            }
            other => panic!("expected System One, got {}", other.family()),
        };
        let mut sent = self.sent.lock().unwrap();
        sent.push((family, url, call.body));
        let built = sent
            .iter()
            .filter(|(family, ..)| *family == "systemone-segments")
            .count();
        Ok(match call.wire {
            CompletionWire::Segments(_) => CompletionReply::Segment(
                serde_json::from_value(
                    json!({"segment": format!("seg-{built}"), "tokens": 40, "bytes": 18, "built": true}),
                )
                .unwrap(),
            ),
            _ => CompletionReply::SystemOne(
                serde_json::from_value(json!({
                    "model": INFERENCE_SERVED_NAME,
                    "answers": {"broken": {"type": "noul", "noul": 0.8}},
                    "usage": {"input_tokens": 1000, "cached_tokens": 900}
                }))
                .unwrap(),
            ),
        })
    }
}

/// The named decision door, through placement, a System One deployment whose
/// profile declares every optional input, and zero-data-retention admission:
/// the segment is built once and named by id on both calls, the images and
/// both adapters reach the decision body, and the reply reports the cached
/// share of its prompt.
#[tokio::test(flavor = "multi_thread")]
async fn a_system_one_inference_decision_sends_segments_images_and_adapters() {
    let mut orch = seeded_orchestrator().await;
    let server = Arc::new(SystemOneServer::default());
    orch.models_runtime = ModelRuntime {
        complete: server.clone(),
        ..orch.models_runtime.clone()
    };
    seed_inference_declaring(
        &orch,
        "\n    decideWire: systemone\n    decideSupportsSegments: true\n    decideSupportsImages: true\n    decideSupportsPostContextAdapters: true\n    verbs: [complete, session, decide]\n    modalities: {input: [text, image], output: [text, decisions]}",
    )
    .await;
    // Placement holds the deployment resident once it is asked for, which
    // is what lists the model's decide offer.
    let warm = orch.clone();
    tokio::task::spawn_blocking(move || {
        super::inference_route::ready_blocking(
            &warm,
            INFERENCE_MODEL,
            VerbKind::Decide,
            "a decision",
            Some(Duration::from_secs(10)),
            || false,
            |_| {},
        )
    })
    .await
    .unwrap()
    .unwrap();
    let request = || {
        serde_json::from_value::<super::decide::DecideRequest>(json!({
            "model": INFERENCE_MODEL,
            "provider": crate::backends::inference::INFERENCE_BACKEND_KEY,
            "input": "Did the layout break?",
            "questions": [{"name": "broken", "type": "predicate",
                           "instructions": "Is the layout broken?", "adapter": "layout-v1"}],
            "requirements": {"zeroDataRetention": true},
            "segments": [{"content": "<main>hello</main>", "path": "index.html"}],
            "images": ["data:image/png;base64,QkVGT1JF", "data:image/png;base64,QUZURVI="],
            "adapter": "triage-v2"
        }))
        .unwrap()
    };
    let first = orch.decide_named(None, request()).await.unwrap();
    let second = orch.decide_named(None, request()).await.unwrap();

    let sent = server.sent.lock().unwrap().clone();
    assert_eq!(
        sent.iter().map(|(family, ..)| *family).collect::<Vec<_>>(),
        ["systemone-segments", "systemone", "systemone"],
        "the segment is built once"
    );
    assert!(sent
        .iter()
        .all(|(_, url, _)| url.ends_with("/v1/systemone")));
    assert_eq!(
        sent[0].2,
        json!({"model": INFERENCE_SERVED_NAME, "content": "<main>hello</main>", "path": "index.html"})
    );
    for (_, _, body) in &sent[1..] {
        assert_eq!(body["model"], INFERENCE_SERVED_NAME);
        assert_eq!(
            body["state"],
            json!({"segments": ["seg-1"], "text": "Did the layout break?"})
        );
        assert_eq!(
            body["images"],
            json!([
                "data:image/png;base64,QkVGT1JF",
                "data:image/png;base64,QUZURVI="
            ])
        );
        assert_eq!(body["adapter"], "triage-v2");
        assert_eq!(body["questions"]["broken"]["adapter"], "layout-v1");
    }
    assert!(first.zero_data_retention.is_some(), "{first:?}");
    let reply = serde_json::to_value(&second).unwrap();
    assert_eq!(reply["cachedInputTokens"], 900);
    assert_eq!(reply["inputTokens"], 1000);
    assert_eq!(reply["offer"]["wire"], "systemone");
}
