use cairn_core::internal::fleet::TestingFleetExt as _;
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

use cairn_core::credentials::{ActualTargetKind, ApiProvider, ProviderAuth};
use cairn_core::internal::agent_process::process::PauseIntent;
use cairn_core::internal::backends::{
    backend_for_name, launch, AgentPermissions, CompletionMessage, CompletionRequest,
    CompletionRole, SessionStart,
};
use cairn_core::internal::orchestrator::models::testing::{
    config, identity, seeded_orchestrator, InertHost, CLAUDE_KEY, CODEX_KEY, PROJECT_DOCTRINE,
};
use cairn_core::internal::orchestrator::models::ModelRuntime;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::decision::DecisionFailure;
use cairn_core::models::{Fence, Model};

const OPENROUTER_KEY: &str = "sk-or-coverage-key";
const OPENCODE_KEY: &str = "sk-oc-coverage-key";
const TYPESAFE_KEY: &str = "ts-coverage-key";
const WAIT: Duration = Duration::from_secs(20);

const INFERENCE_MODEL: &str = "coverage/Coverage-Chat";
const INFERENCE_SERVED_NAME: &str = "coverage-engine-chat";
const INFERENCE_CHAT_URL: &str = "http://127.0.0.1:9/v1/chat/completions";

#[derive(Debug, Clone)]
struct Sent {
    key: String,
    delivery: &'static str,
    wire: Wire,
    model: Option<String>,
    chat_url: Option<String>,
}

#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<String>>,
    sent: Mutex<Vec<Sent>>,
    released: Mutex<bool>,
    gate: Condvar,
    open_outputs: Mutex<Vec<Sender<Vec<u8>>>>,
    open_notifications: Mutex<Vec<Sender<Value>>>,
    server_notifications: Mutex<Option<Sender<Value>>>,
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

const CLAUDE_ANSWER: &str = "claude answer";
const CODEX_ANSWER: &str = "codex answer";
const SCHEMA_ANSWER: &str = r#"{"answer":"yes"}"#;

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
    ) -> Result<(), cairn_models::interface::session::InputError> {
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
    fn send(
        &mut self,
        _input: &SessionInput<'_>,
    ) -> Result<(), cairn_models::interface::session::InputError> {
        Err("a one-shot takes one turn".to_string().into())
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
    ) -> Result<(), cairn_models::interface::session::InputError> {
        self.recorder.record(format!("{}:open_turn", self.provider));
        Ok(())
    }
    fn send(
        &mut self,
        _input: &SessionInput<'_>,
    ) -> Result<(), cairn_models::interface::session::InputError> {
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

struct HeldOutput {
    rx: Receiver<Vec<u8>>,
}

impl Read for HeldOutput {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let Ok(bytes) = self.rx.recv() else {
            return Ok(0);
        };
        assert!(bytes.len() <= out.len(), "one scripted chunk per read");
        out[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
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

const TERMS_REFUSAL: &str = "API Error: 400 We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.";

const TERMS_SENTENCE: &str = "We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.";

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

struct Plan {
    model: &'static str,
    launch: Vec<String>,
    one_shot: Option<String>,
    warm: Option<&'static str>,
    decide: Option<String>,
    logprobs_decide: Option<String>,
    routed: Option<Routed>,
}

struct Routed {
    chat_url: &'static str,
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
    orch.turn_end_tails.set_inline(true);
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
    let mut enabled = orch.enabled_providers();
    enabled.push("typesafe".to_string());
    orch.update_settings(cairn_core::models::UpdateSettings {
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
    orch.model_catalog.write().unwrap().insert(
        "typesafe".to_string(),
        ProviderModelCatalog {
            backend: "typesafe".to_string(),
            models: cairn_core::internal::backends::typesafe::declared_models(),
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

async fn seed_inference(orch: &Orchestrator) {
    seed_inference_declaring(orch, "").await;
}

async fn seed_inference_declaring(orch: &Orchestrator, profile: &str) {
    seed_inference_variant(orch, profile, "coverage").await;
}

async fn seed_inference_variant(orch: &Orchestrator, profile: &str, prefix: &str) {
    cairn_core::security::secret_store::open_for_test();
    use cairn_common::executor_protocol::{GpuDevice, GpuMemory, GpuVendor, HostHealth};
    use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
    use cairn_db::turso::params;

    orch.fleet.seed_host_for_test(
        &format!("{prefix}-box"),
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
        .replace("coverage", prefix)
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
         VALUES (?1, ?2, NULL, 1)",
        params![
            format!("{prefix}-deployment"),
            serde_json::to_string(&healthy).unwrap()
        ],
    )
    .await
    .unwrap();

    assert!(
        !orch.provider_enabled(cairn_core::internal::backends::inference::INFERENCE_BACKEND_KEY)
    );
    orch.refresh_provider_model_catalog_blocking(
        cairn_core::internal::backends::inference::INFERENCE_BACKEND_KEY,
    );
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

async fn give_run_a_job(orch: &Orchestrator, run_id: &str) {
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws-{run_id}', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-{run_id}', 'ws-{run_id}', 'P', 'pjob', '/tmp/pjob', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job-{run_id}', 'proj-{run_id}', 'running', 1, 1);
             UPDATE runs SET job_id = 'job-{run_id}' WHERE id = '{run_id}';"
        ))
        .await
        .unwrap();
}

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
        if key == "agy" {
            give_run_a_job(&orch, &run_id).await;
        }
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
        wait_for_events(&orch, &run_id, "system:prompt", PROJECT_DOCTRINE).await;
        wait_for_events(&orch, &run_id, "system:prompt", r#""kind":"project""#).await;

        if let Some(provider) = plan.warm {
            let state = orch.process_state.clone();
            let (run, session) = (run_id.clone(), session_id.clone());
            tokio::task::spawn_blocking(move || {
                cairn_core::internal::backends::stdin::send_user_message(
                    &state,
                    &run,
                    &MessageContent::text("warm"),
                    &session,
                    None,
                    cairn_models::interface::session::InputAuthor::Operator,
                )
                .unwrap();
                cairn_core::internal::backends::stdin::send_interrupt(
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
                        segments: Vec::new(),
                        segment_codec: None,
                        segment_frame: None,
                    },
                )
            })
            .await
            .unwrap();
            assert!(outcome.is_err(), "{key}: the recorder refuses every call");
            assert!(recorder.saw(&call), "{key} one-shot did not reach Complete");
        }

        if let Some(call) = &plan.logprobs_decide {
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

    let requests = cairn_core::internal::fleet::models::store::load_every_request(&orch.db.local)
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
                cairn_core::internal::fleet::models::requests::RequestState::Ready { .. }
            ),
            "{request:?}"
        );
    }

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

#[derive(Default)]
struct AnsweringChat(Mutex<Vec<(String, String, Value)>>);

impl Complete for AnsweringChat {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let CompletionWire::Chat(endpoint) = &call.wire else {
            panic!("expected a chat, got {}", call.wire.family());
        };
        self.0.lock().unwrap().push((
            call.wire.backend_key().to_string(),
            endpoint.chat_url.clone(),
            call.body,
        ));
        Ok(CompletionReply::Chat(
            serde_json::from_value(json!({
                "choices": [{"message": {"role": "assistant", "content": "inference answer"},
                             "finish_reason": "stop"}]
            }))
            .unwrap(),
        ))
    }
}

async fn say_to_thread(orch: &Orchestrator, job: &str, text: &'static str, settled: i64) {
    let (sender, target) = (orch.clone(), job.to_string());
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::continue_job_or_enqueue(
            &sender,
            &target,
            Some(text),
            None,
            None,
        )
    })
    .await
    .unwrap()
    .unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        let complete = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM turns WHERE job_id = ?1 AND state = 'complete'",
                (job.to_string(),),
            )
            .await
            .unwrap();
        if complete == Some(settled) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{text:?} never completed turn {settled}: {}",
            stored_text(orch).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_created_on_an_inference_model_talks_to_its_deployment() {
    let mut orch = seeded_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let chat = Arc::new(AnsweringChat::default());
    orch.models_runtime = ModelRuntime {
        complete: chat.clone(),
        ..orch.models_runtime.clone()
    };
    seed_inference(&orch).await;
    let warm = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::inference_route::ready_blocking(
            &warm,
            INFERENCE_MODEL,
            VerbKind::Session,
            "the ready card",
            Some(Duration::from_secs(10)),
            || false,
            |_| {},
        )
    })
    .await
    .unwrap()
    .unwrap();
    let agents = orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(
        agents.join("thread.md"),
        "---\nname: Thread\ndescription: Holds a topic\n---\nHold the topic.\n",
    )
    .unwrap();
    let repo = tempfile::tempdir().unwrap();
    let db = orch.db.local.clone();
    db.execute_script(format!(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('chat-ws', 'Chat', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('chat-project', 'chat-ws', 'Chat', 'CHAT', '{}', 1, 1);",
        repo.path().display()
    ))
    .await
    .unwrap();

    let inference = cairn_core::internal::backends::inference::INFERENCE_BACKEND_KEY;
    let thread = cairn_core::threads::crud::create_with_admission(
        &orch,
        &db,
        cairn_core::models::CreateThread {
            project_id: "chat-project".into(),
            name: Some("local-model".into()),
            jurisdiction: None,
            definition: None,
            model: Some(cairn_core::models::ModelSelection::new(
                inference,
                Model::new(INFERENCE_MODEL),
            )),
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    let job = cairn_core::threads::ensure_thread_session(&db, &thread.id)
        .await
        .unwrap();

    say_to_thread(&orch, &job, "first question", 1).await;
    say_to_thread(&orch, &job, "second question", 2).await;

    let sent = chat.0.lock().unwrap().clone();
    for question in ["first question", "second question"] {
        assert!(
            sent.iter()
                .any(|(_, _, body)| body.to_string().contains(question)),
            "{question:?} never reached the deployment"
        );
    }
    for (backend, url, body) in &sent {
        assert_eq!(
            (backend.as_str(), url.as_str(), body["model"].as_str()),
            (inference, INFERENCE_CHAT_URL, Some(INFERENCE_SERVED_NAME))
        );
    }
    let sessions = db
        .query_all(
            "SELECT s.backend, j.model FROM sessions s JOIN jobs j ON j.id = s.job_id WHERE j.id = ?1",
            (job,),
            |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        sessions,
        [(inference.to_string(), INFERENCE_MODEL.to_string())],
        "the thread keeps one inference session"
    );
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
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
    }
}

async fn complete_on(
    orch: &Orchestrator,
    key: &'static str,
    request: CompletionRequest,
) -> Result<cairn_core::internal::backends::CompletionOutcome, launch::LaunchError> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        launch::complete(&orch, key, backend_for_name(Some(key)).as_ref(), request)
    })
    .await
    .unwrap()
}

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

#[tokio::test(flavor = "multi_thread")]
async fn claude_and_codex_serve_responses_through_the_facet() {
    use cairn_models::subscription::testing::TempHomes;

    let recorder = Arc::new(Recorder::default());
    let mut orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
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
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string(), "codex".to_string()]),
        ..Default::default()
    })
    .unwrap();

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
    let era = cairn_core::responses::parse_definition(
        "---\nname: Coverage\ndescription: a coverage response\ntimeout: 30s\n---\nSay hi",
    )
    .unwrap();
    let refused = cairn_core::responses::invoke_definition(
        &orch,
        &era,
        &json!({}),
        "builtin:coverage",
        cairn_core::responses::ResponseCaller::Internal {
            label: "coverage".into(),
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            refused,
            cairn_core::responses::ResponseError::BackendUnavailable(_)
        ),
        "{refused:?}"
    );
    assert!(
        recorder.calls.lock().unwrap().is_empty(),
        "nothing launched"
    );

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
    let capabilities = cairn_core::responses::model_capabilities(&orch, None, None, None);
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

    let journaled = cairn_core::responses::invoke_definition(
        &orch,
        &era,
        &json!({}),
        "builtin:coverage",
        cairn_core::responses::ResponseCaller::Internal {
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

fn terms_hold(
    orch: &Orchestrator,
    account_id: &str,
) -> Option<cairn_core::credentials::AccountHold> {
    orch.get_credential_store()?
        .accounts
        .into_iter()
        .find(|account| account.id == account_id)?
        .health?
        .held
        .filter(|hold| hold.kind == cairn_core::credentials::AccountHoldKind::TermsAcceptance)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_claude_one_shot_names_the_account_it_ran_on() {
    use cairn_models::subscription::testing::TempHomes;

    let recorder = Arc::new(Recorder::default());
    let mut orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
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
    orch.update_settings(cairn_core::models::UpdateSettings {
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

    let definition = cairn_core::responses::parse_definition(
        "---\nname: Refused\ndescription: a refused response\nmodels: [claude/haiku]\ntimeout: 30s\n---\nSay hi",
    )
    .unwrap();
    let refused = cairn_core::responses::invoke_definition(
        &orch,
        &definition,
        &json!({}),
        "builtin:refused",
        cairn_core::responses::ResponseCaller::Internal {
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

#[tokio::test(flavor = "multi_thread")]
async fn a_terms_refused_claude_one_shot_is_served_on_the_next_account() {
    use cairn_models::subscription::testing::TempHomes;
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};

    let recorder = Arc::new(Recorder::default());
    let mut orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let homes = TempHomes::new(orch.config_dir.join("claude-profiles"));
    orch.subscriptions = Arc::new(homes.clone());
    orch.update_settings(cairn_core::models::UpdateSettings {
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

#[tokio::test(flavor = "multi_thread")]
async fn decisions_launch_only_on_a_decision_capable_offer() {
    use cairn_core::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling};
    use cairn_core::models::decision::{DecisionNode, MeasuredBy};
    use cairn_models::interface::OfferQuery;
    use cairn_models::subscription::testing::TempHomes;

    let recorder = Arc::new(Recorder::default());
    let mut orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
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
    orch.update_settings(cairn_core::models::UpdateSettings {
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

#[derive(Default)]
struct ScriptedClaude {
    created: Mutex<std::collections::HashSet<String>>,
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

    launch_claude(&orch, "run-1", "sess-a-rejected").await;
    let (status, exit_reason, error) = settled_run(&orch, "run-1").await;
    assert_eq!(status, "crashed");
    assert_eq!(exit_reason.as_deref(), Some("session_start_rejected"));
    assert!(error.is_some_and(|error| !error.is_empty()));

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

struct GatedDownload {
    bytes: Vec<u8>,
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
            cairn_core::internal::orchestrator::models::resolve_managed_cli(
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
        &cairn_core::execution::jobs::replacement::ReplacementContinuation::Held {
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

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_ending_past_the_soft_threshold_gets_its_handoff_from_a_pinned_snapshot() {
    use cairn_core_base::storage::RowExt;

    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    let host = Arc::new(PipedHost::default());
    let homes = tempfile::tempdir().unwrap();
    orch.subscriptions = Arc::new(cairn_models::subscription::testing::TempHomes::new(
        homes.path(),
    ));
    orch.models_runtime.claude = Arc::new(cairn_models::session::claude::ClaudeCli);
    orch.models_runtime.host = host.clone();
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "Snapshot account".to_string(),
            ProviderAuth::ClaudeProfile {
                oauth: Some(
                    json!({"accessToken": "at-snapshot", "expiresAt": 4_102_444_800_000i64})
                        .to_string(),
                ),
            },
            None,
        )
        .unwrap()
        .id;
    orch.db
        .local
        .execute_script(format!(
            r#"INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
                 VALUES ('ws-roll', 'Workspace', 1, 1);
               INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p-roll', 'ws-roll', 'Project', 'proll', '/tmp/proll', 1, 1);
               INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('i-roll', 'p-roll', 7, 'Port', 'active', 1, 1);
               INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('e-roll', 'recipe', 'i-roll', 'p-roll', 'running', 1, 1);
               INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, model, created_at, updated_at)
                 VALUES ('j-roll', 'e-roll', 'i-roll', 'p-roll', 'running', 'builder', 'builder', 'opus', 1, 1);
               INSERT INTO sessions(id, job_id, backend, backend_id, account_id, status, sequence, created_at, updated_at)
                 VALUES ('s-roll', 'j-roll', 'claude', 'native-roll', '{account}', 'open', 1, 1, 1);
               UPDATE jobs SET current_session_id = 's-roll' WHERE id = 'j-roll';
               INSERT INTO runs(id, job_id, session_id, project_id, status, run_seq, created_at, updated_at)
                 VALUES ('r-roll', 'j-roll', 's-roll', 'p-roll', 'live', 1, 1, 1);
               INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('t-roll', 's-roll', 'r-roll', 'j-roll', 1, 'complete', 'initial', 1, 1);
               INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
                 VALUES ('u-roll', 'r-roll', 's-roll', 't-roll', 1, 1, 'user',
                         '{{"eventType":"user","content":"Port the lexer"}}', 1),
                        ('a-roll', 'r-roll', 's-roll', 't-roll', 2, 1, 'assistant',
                         '{{"eventType":"assistant","content":"Ported.","isError":false,"raw":{{"uuid":"anchor-roll"}}}}', 1);"#
        ))
        .await
        .unwrap();
    let occupancy = |used: i64| cairn_core::models::ContextTokenState {
        run_id: "r-roll".to_string(),
        session_id: Some("s-roll".to_string()),
        backend: "claude".to_string(),
        model: Some("opus".to_string()),
        used_tokens: used,
        context_window: Some(200_000),
        auto_compact_limit: None,
        reasoning_tokens: None,
        last_output_tokens: None,
        captured_at: 1,
        estimate: false,
    };
    let end_turn = || {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::rollover::after_turn(&orch, "j-roll", "t-roll")
        })
    };
    {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::internal::orchestrator::session::persist_system_prompt_event(
                &orch,
                "r-roll",
                Some("s-roll"),
                "claude",
                &[
                    cairn_core::internal::orchestrator::session::PromptSegment::new(
                        cairn_core::internal::orchestrator::session::SEGMENT_KIND_CAIRN,
                        "PARENT SYSTEM PROMPT",
                    ),
                ],
            )
        })
        .await
        .unwrap();
    }
    orch.store_context_token_snapshot(occupancy(139_000));
    end_turn().await.unwrap();
    assert_eq!(host.count(), 0, "below 70% nothing is copied");
    orch.store_context_token_snapshot(occupancy(141_000));
    end_turn().await.unwrap();

    let rollover = || async {
        orch.db
            .local
            .query_opt(
                "SELECT status, COALESCE(summary, failure, ''), through_event_id,
                        COALESCE(input_tokens, 0), COALESCE(cached_tokens, 0), refused_calls
                 FROM session_rollovers WHERE job_id = 'j-roll'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                        row.i64(5)?,
                    ))
                },
            )
            .await
            .unwrap()
    };
    let deadline = Instant::now() + WAIT;
    while host.count() == 0 {
        let state = rollover().await;
        assert!(
            Instant::now() < deadline && state.as_ref().is_none_or(|row| row.0 != "failed"),
            "the snapshot never launched: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(rollover().await.unwrap().0, "pending");
    host.get(0, |snapshot| {
        assert_eq!(snapshot.flag("--resume"), Some("native-roll"));
        assert_eq!(snapshot.flag("--resume-session-at"), Some("anchor-roll"));
        for flag in ["--fork-session", "--no-session-persistence"] {
            assert!(snapshot.args.iter().any(|arg| arg == flag), "{flag}");
        }
        assert!(snapshot.flag("--mcp-config").unwrap().contains("cairn"));
    });
    end_turn().await.unwrap();
    assert_eq!(host.count(), 1, "one snapshot per covered turn");

    let tool = json!({"type": "assistant", "uuid": "tool-line", "message": {"id": "m1", "type": "message", "role": "assistant",
        "model": "opus", "content": [{"type": "tool_use", "id": "t1", "name": "mcp__cairn__read", "input": {}}],
        "usage": {"input_tokens": 1, "output_tokens": 1}}, "session_id": "snap"});
    let result = json!({"type": "result", "subtype": "success", "is_error": false, "duration_ms": 1,
        "duration_api_ms": 1, "num_turns": 1, "result": "The lexer is the real cause.", "session_id": "snap",
        "total_cost_usd": 0.01, "usage": {"input_tokens": 10, "output_tokens": 5,
        "cache_read_input_tokens": 85, "cache_creation_input_tokens": 5}});
    for line in [tool, result] {
        host.outputs.lock().unwrap()[0]
            .send(format!("{line}\n").into_bytes())
            .unwrap();
    }
    let deadline = Instant::now() + WAIT;
    while rollover().await.unwrap().0 == "pending" {
        assert!(Instant::now() < deadline, "the snapshot never settled");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        rollover().await.unwrap(),
        (
            "ready".to_string(),
            "The lexer is the real cause.".to_string(),
            "a-roll".to_string(),
            100,
            85,
            1
        )
    );
    let request = host.get(0, |snapshot| {
        String::from_utf8(snapshot.stdin.lock().unwrap().clone()).unwrap()
    });
    assert!(
        request.contains("`cairn:~/chat/turn/1`: Port the lexer"),
        "{request}"
    );
    let parent = orch
        .db
        .local
        .query_opt_text(
            "SELECT s.status || ':' || j.current_session_id || ':' || COUNT(e.id)
             FROM jobs j JOIN sessions s ON s.id = 's-roll' JOIN events e ON e.session_id = s.id
             WHERE j.id = 'j-roll' AND e.event_type <> 'system:prompt'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(parent.as_deref(), Some("open:s-roll:2"));
    assert!(!orch.process_state.has_process("r-roll").unwrap_or(false));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_held_claude_replacement_delivers_its_correction_once_through_the_actual_start() {
    let recorder = Arc::new(Recorder::default());
    let (mut orch, _) = orchestrator(&recorder).await;
    let host = Arc::new(PipedHost::default());
    orch.models_runtime.claude = Arc::new(cairn_models::session::claude::ClaudeCli);
    orch.models_runtime.host = host.clone();

    let open_held = |job: &str, operation: &str, run: &str, rewind| {
        let open = cairn_core::internal::backends::claude::ClaudeOpenConfig {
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
        let key = cairn_core::internal::backends::claude_held::HeldKey {
            operation_id: operation.to_string(),
            job_id: job.to_string(),
            run_id: run.to_string(),
        };
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let segments = open.prompt_segments();
            cairn_core::internal::backends::claude_held::open(&orch, key, open, segments)
        })
    };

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

    installed_held_replacement(&orch, "lost", "run-lost", "run-lost", "SAFE-PREFIX-LOST").await;
    start_claude_run(&orch, "run-lost", "sess-lost", "CORRECTED-LOST").await;
    assert_eq!(host.count(), 2);
    host.get(1, |fresh| {
        assert_eq!(fresh.flag("--session-id"), Some("sess-lost"));
        assert_eq!(fresh.flag("--resume"), None);
        assert_eq!(fresh.flag("--resume-session-at"), None);
        let inputs = fresh.inputs();
        assert_eq!(inputs.len(), 1);
        let seed = inputs[0].find("SAFE-PREFIX-LOST").unwrap();
        assert!(
            inputs[0][seed..].contains("\">\nCORRECTED-LOST\n</operator-message"),
            "his correction is quoted behind the seed: {}",
            inputs[0]
        );
    });
    assert_eq!(
        events_like(&orch, "run-lost", "user:seed", "SAFE-PREFIX-LOST").await,
        1
    );
    assert_eq!(
        events_like(&orch, "run-lost", "system:session_boundary", "").await,
        1
    );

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
            cairn_core::execution::jobs::replacement::launch_for_turn(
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
    let seeded = cairn_core::execution::jobs::lifecycle::apply_reseed_seed(
        launch.message.text(),
        Some(&cairn_core::execution::jobs::lifecycle::ReseedOutcome {
            new_session_id: "sess-other".to_string(),
            seed_content: seed.expect("a launch on another run is seeded"),
            handoff: None,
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
            cairn_core::internal::orchestrator::lifecycle::operator_stop_job(
                &orch,
                "job-stop",
                cairn_core::internal::orchestrator::lifecycle::StopOrigin::StopButton,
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
    cairn_core::internal::backends::claude_held::discard(&orch, "job-stop", "op-stop-next");
    cairn_core::internal::backends::claude_held::discard(&orch, "job-other", "op-other-next");
    cairn_core::internal::backends::claude_held::discard(&orch, "job-unrelated", "op-unrelated");

    host.outputs.lock().unwrap().clear();
    recorder.release();
}

#[derive(Default)]
struct SystemOneServer {
    sent: Mutex<Vec<(&'static str, String, Value)>>,
}

impl Complete for SystemOneServer {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let (family, url) = match call.wire {
            CompletionWire::SystemOne(endpoint)
            | CompletionWire::Segments(endpoint)
            | CompletionWire::SegmentCheck(endpoint) => (call.wire.family(), endpoint.url.clone()),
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
            CompletionWire::SegmentCheck(_) => {
                let ids = sent.last().unwrap().2["segments"].as_array().unwrap();
                CompletionReply::SegmentCheck(
                    serde_json::from_value(json!({
                        "present": ids, "missing": [], "hits": ids.len(), "total": ids.len()
                    }))
                    .unwrap(),
                )
            }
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

#[tokio::test(flavor = "multi_thread")]
async fn a_system_one_inference_decision_sends_segments_images_and_adapters() {
    let mut orch = seeded_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let server = Arc::new(SystemOneServer::default());
    orch.models_runtime = ModelRuntime {
        complete: server.clone(),
        ..orch.models_runtime.clone()
    };
    seed_inference_declaring(
        &orch,
        "\n    decideWire: systemone\n    decideSupportsSegments: true\n    decideSupportsImages: true\n    decideSupportsPostContextAdapters: true\n    decideSegmentCodecs: [codec-a]\n    decideSegmentFrames: [frame/1]\n    verbs: [complete, session, decide]\n    modalities: {input: [text, image], output: [text, decisions]}",
    )
    .await;
    let request = || {
        serde_json::from_value::<cairn_models::interface::decide::DecideRequest>(json!({
            "model": INFERENCE_MODEL,
            "provider": cairn_core::internal::backends::inference::INFERENCE_BACKEND_KEY,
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
    let warm = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::inference_route::ready_blocking(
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
    let first = orch.decide_named(None, request()).await.unwrap();
    orch.segment_ids = Arc::new(
        cairn_core::internal::orchestrator::decide::decision_segment_cache(&orch.config_dir),
    );
    let second = orch.decide_named(None, request()).await.unwrap();

    let sent = server.sent.lock().unwrap().clone();
    assert_eq!(
        sent.iter().map(|(family, ..)| *family).collect::<Vec<_>>(),
        [
            "systemone-segments",
            "systemone",
            "systemone-segments-check",
            "systemone"
        ],
        "the segment is built once"
    );
    assert!(sent
        .iter()
        .all(|(_, url, _)| url.ends_with("/v1/systemone")));
    assert_eq!(
        sent[0].2,
        json!({"model": INFERENCE_SERVED_NAME, "content": "<main>hello</main>", "path": "index.html"})
    );
    for (_, _, body) in [&sent[1], &sent[3]] {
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

    let formatted = |codec: &str| cairn_models::interface::decide::DecideRequest {
        segment_codec: Some(codec.into()),
        segment_frame: Some("frame/1".into()),
        ..request()
    };
    let refused = orch
        .decide_named(None, formatted("codec-z"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("'codec-z' in segmentCodecs (it lists codec-a)"),
        "{refused}"
    );
    assert_eq!(
        server.sent.lock().unwrap().len(),
        sent.len(),
        "nothing was sent"
    );
    orch.decide_named(None, formatted("codec-a")).await.unwrap();
    let sent = server.sent.lock().unwrap()[sent.len()..].to_vec();
    assert_eq!(sent.len(), 2, "another format is another segment");
    assert_eq!(sent[0].2["codec"], "codec-a");
    assert_eq!(sent[0].2["frame"], "frame/1");
    assert_eq!(
        sent[1].2["state"],
        json!({"segments": ["seg-2"], "text": "Did the layout break?", "frame": "frame/1"})
    );

    let legacy = orch.config_dir.join("instinct-segment-ids-v1.json");
    std::fs::write(&legacy, b"obsolete").unwrap();
    orch.segment_ids = Arc::new(
        cairn_core::internal::orchestrator::decide::decision_segment_cache(&orch.config_dir),
    );
    assert!(!legacy.exists());

    let shadow_model = "shadow-coverage/Coverage-Chat";
    let shadow_served = "shadow-coverage-engine-chat";
    seed_inference_variant(
        &orch,
        "\n    decideWire: systemone\n    decideSupportsSegments: true\n    decideSegmentCodecs: [codec-a]\n    decideSegmentFrames: [frame/1]\n    verbs: [complete, session, decide]",
        "shadow-coverage",
    )
    .await;
    let warm = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::inference_route::ready_blocking(
            &warm,
            shadow_model,
            VerbKind::Decide,
            "shadow segment cache test",
            Some(Duration::from_secs(10)),
            || false,
            |_| {},
        )
    })
    .await
    .unwrap()
    .unwrap();

    let project = "project-coverage";
    let shadow_offer = orch
        .resident_shadow_offer(project, shadow_model, "codec-a", "frame/1")
        .unwrap();
    let shadow_request = cairn_models::interface::decide::DecideRequest {
        model: Some(shadow_model.into()),
        adapter: None,
        images: Vec::new(),
        questions: serde_json::from_value(json!([
            {"name": "broken", "type": "predicate", "instructions": "Is the layout broken?"}
        ]))
        .unwrap(),
        requirements: Default::default(),
        ..formatted("codec-a")
    };
    let shadow = |worker: Orchestrator| {
        let offer = shadow_offer.clone();
        let request = shadow_request.clone();
        tokio::task::spawn_blocking(move || {
            worker.decide_shadow_blocking(
                project,
                &offer,
                &request,
                Instant::now() + Duration::from_secs(5),
            )
        })
    };
    let before_shadow = server.sent.lock().unwrap().len();
    let (_, cold) = shadow(orch.clone()).await.unwrap().unwrap();
    assert_eq!(cold.built, 1);
    assert_eq!(cold.checked_hits, 0);
    orch.segment_ids = Arc::new(
        cairn_core::internal::orchestrator::decide::decision_segment_cache(&orch.config_dir),
    );
    let (_, warm) = shadow(orch.clone()).await.unwrap().unwrap();
    assert_eq!(warm.checked_hits, 1);
    assert_eq!(warm.built, 0);
    orch.decide_named(None, formatted("codec-a")).await.unwrap();

    let sent = server.sent.lock().unwrap();
    let sent = &sent[before_shadow..];
    assert_eq!(
        sent.iter().map(|(family, ..)| *family).collect::<Vec<_>>(),
        [
            "systemone-segments",
            "systemone",
            "systemone-segments-check",
            "systemone",
            "systemone-segments-check",
            "systemone"
        ]
    );
    assert_eq!(sent[0].2["model"], shadow_served);
    assert_eq!(sent[2].2["model"], shadow_served);
    assert_eq!(sent[2].2["segments"], json!(["seg-3"]));
    assert_eq!(sent[4].2["model"], INFERENCE_SERVED_NAME);
    assert_eq!(sent[4].2["segments"], json!(["seg-2"]));
    let cache_dir = orch
        .config_dir
        .join(cairn_common::home_retention::SEGMENT_IDS_DIR);
    assert_eq!(std::fs::read_dir(cache_dir).unwrap().count(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn shadow_decide_does_not_request_a_load_when_residency_is_lost() {
    use cairn_core_base::storage::RowExt;

    let mut orch = seeded_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let server = Arc::new(SystemOneServer::default());
    orch.models_runtime = ModelRuntime {
        complete: server.clone(),
        ..orch.models_runtime.clone()
    };
    let project = "project-coverage";
    assert!(orch
        .resident_shadow_offer(project, INFERENCE_MODEL, "codec-a", "frame/1")
        .is_none());
    seed_inference_declaring(
        &orch,
        "\n    decideWire: systemone\n    decideSupportsSegments: true\n    decideSegmentCodecs: [codec-a]\n    decideSegmentFrames: [frame/1]\n    verbs: [complete, session, decide]",
    )
    .await;
    let warm = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::inference_route::ready_blocking(
            &warm,
            INFERENCE_MODEL,
            VerbKind::Decide,
            "shadow test setup",
            Some(Duration::from_secs(10)),
            || false,
            |_| {},
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert!(orch
        .resident_shadow_offer(project, INFERENCE_MODEL, "unsupported", "frame/1")
        .is_none());
    let offer = orch
        .resident_shadow_offer(project, INFERENCE_MODEL, "codec-a", "frame/1")
        .expect("test setup makes the segment offer resident");
    orch.db
        .local
        .execute(
            "DELETE FROM inference_deployment_state WHERE deployment_id = 'coverage-deployment'",
            (),
        )
        .await
        .unwrap();
    let count = || async {
        orch.db
            .local
            .query_one("SELECT COUNT(*) FROM inference_requests", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap()
    };
    let before = count().await;
    let request = serde_json::from_value::<cairn_models::interface::decide::DecideRequest>(json!({
        "input": "Check this sealed change",
        "questions": [{"name": "broken", "type": "predicate", "instructions": "Does it break?"}],
        "segments": [{"content": "fn main() {}", "path": "src/main.rs"}],
        "segmentCodec": "codec-a",
        "segmentFrame": "frame/1"
    }))
    .unwrap();
    let worker = orch.clone();
    let result = tokio::task::spawn_blocking(move || {
        worker.decide_shadow_blocking(
            project,
            &offer,
            &request,
            std::time::Instant::now() + Duration::from_secs(5),
        )
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert!(server.sent.lock().unwrap().is_empty());
    assert_eq!(count().await, before, "lost residency never files a load");
}
