use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_models::codex::app_server::AppServerClient;
use cairn_models::interface::session::{
    ApprovalMode, CodexNativeTools, CodexServer, CodexSpec, CodexToolScope, InputAuthor,
    LaunchedSession, NativeGoal, ProviderSpec, SecretEnv, SessionEvents, SessionProvider,
    SessionSpec, SessionStart,
};
use cairn_models::session::codex::{CodexAppServer, CodexControl};
use cairn_models::session::mcp::McpServers;
use cairn_models::types::usage::ProviderUsageSnapshot;
use cairn_models::wire::codex_app_server::{Notification, ProviderTurnStatus};
use cairn_models::wire::MessageContent;
use cairn_session::backends::codex::pool::{
    AttachmentKind, CodexAppServerPool, PoolHost, PooledAttachment, ServerLoss, SlotTicket,
};
use crossbeam_channel::{Receiver, Sender};
use serde_json::Value;

use crate::env::{thread_of, ContractEnv, FAKE_MODEL};

pub const WAIT: Duration = Duration::from_secs(30);

struct LossObserver(Sender<ServerLoss>);

impl PoolHost for LossObserver {
    fn refresh_tokens(&self, client: &AppServerClient, id: &Value) {
        let _ = client.respond_error(id, -32000, "codex pool contract has no credential");
    }

    fn standing_token_refusal(&self) -> Option<String> {
        None
    }

    fn account_usage(&self, _: ProviderUsageSnapshot) {}

    fn server_closed(&self, _: &str) {}

    fn server_lost(&self, loss: ServerLoss) {
        let _ = self.0.send(loss);
    }
}

pub struct Harness {
    pub env: ContractEnv,
    pub pool: Arc<CodexAppServerPool>,
    pub losses: Receiver<ServerLoss>,
    host: Arc<dyn PoolHost>,
    children: Mutex<Vec<Arc<AppServerClient>>>,
}

impl Harness {
    pub fn new() -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        Self {
            env: ContractEnv::new().unwrap_or_else(|error| panic!("{error}")),
            pool: Arc::new(CodexAppServerPool::default()),
            losses: rx,
            host: Arc::new(LossObserver(tx)),
            children: Mutex::new(Vec::new()),
        }
    }

    pub fn start(&self, key: &str, mcp: Option<&McpServers>) -> Thread {
        self.open(
            self.pool.reserve_slot(&key.to_owned()),
            mcp,
            SessionStart::New {
                session_id: uuid::Uuid::new_v4().to_string(),
            },
        )
    }

    pub fn open(
        &self,
        mut ticket: SlotTicket,
        mcp: Option<&McpServers>,
        start: SessionStart,
    ) -> Thread {
        let server = self
            .pool
            .start_shard(&mut ticket, |_| {
                let client = self.env.launch_unrouted(mcp, None)?;
                self.children.lock().unwrap().push(client.clone());
                Ok((client, self.host.clone()))
            })
            .expect("start or join the reserved app-server shard");
        let session_id = start.session_id().to_owned();
        let backend_id = start.backend_id().map(str::to_owned);
        let (mut reservation, ticket) = if let Some(thread_id) = &backend_id {
            let mut reservation = server
                .reserve(thread_id, ticket)
                .expect("reserve the resumed thread on its selected shard");
            reservation.opened();
            (Some(reservation), None)
        } else {
            (None, Some(ticket))
        };
        let started = Instant::now();
        let session = CodexAppServer
            .open(
                &self.env.host(),
                SessionSpec {
                    start,
                    model: Some(FAKE_MODEL.to_owned()),
                    effort: None,
                    approval: ApprovalMode::Allow,
                    output_schema: None,
                    cwd: self.env.dir().join("work").to_string_lossy().into_owned(),
                    env: Default::default(),
                    mcp: mcp.cloned(),
                    secrets: SecretEnv::new(),
                    account_id: None,
                    provider: ProviderSpec::Codex(CodexSpec {
                        server: CodexServer::Shared(server.router()),
                        base_instructions: "You are the Codex pool contract test agent.".to_owned(),
                        developer_instructions: None,
                        service_tier: None,
                        native_goal: NativeGoal::Leave,
                        native_tools: CodexNativeTools::None,
                        tool_scope: CodexToolScope::Ordinary,
                        resume_launch: None,
                        resume_fallback: None,
                    }),
                },
            )
            .unwrap_or_else(|error| {
                panic!(
                    "opening pooled Codex session: {error}\n{}",
                    self.env.stderr_tail()
                )
            });
        server.record_thread_start(started.elapsed());
        let thread_id = session
            .facts
            .backend_session_id
            .as_deref()
            .expect("Codex returned no thread ID");
        let SessionEvents::CodexAppServer { current_turn, .. } = &session.events else {
            panic!("expected Codex app-server events");
        };
        let current_turn = current_turn.clone();
        let (kind, run, session_identity) = if mcp.is_some() {
            (
                AttachmentKind::Session,
                Some(uuid::Uuid::new_v4().to_string()),
                Some(session_id.as_str()),
            )
        } else {
            (AttachmentKind::OneShot, None, None)
        };
        let (attachment, notifications) = if let Some(reservation) = reservation.take() {
            assert_eq!(
                Some(thread_id),
                backend_id.as_deref(),
                "resume must not replace the reserved thread"
            );
            reservation.attach(kind, run.as_deref(), session_identity, current_turn.clone())
        } else {
            server.attach(
                thread_id,
                ticket.unwrap(),
                kind,
                run.as_deref(),
                session_identity,
                current_turn.clone(),
            )
        }
        .expect("attach the opened Codex thread and register its route");
        Thread {
            attachment: Arc::new(attachment),
            session,
            notifications,
            current_turn,
            opened: false,
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        for client in self.children.get_mut().unwrap().drain(..) {
            client.shutdown_and_reap(Duration::from_secs(2));
        }
    }
}

pub struct Thread {
    pub attachment: Arc<PooledAttachment>,
    session: LaunchedSession,
    notifications: Receiver<Value>,
    current_turn: Arc<Mutex<Option<String>>>,
    opened: bool,
}

impl Thread {
    pub fn id(&self) -> &str {
        self.attachment.thread_id()
    }

    pub fn control(&mut self) -> &mut CodexControl {
        self.session
            .control
            .as_any_mut()
            .downcast_mut()
            .expect("Codex control")
    }

    pub fn begin(&mut self, text: &str) -> String {
        let content = MessageContent::text(text);
        if self.opened {
            self.control().send_turn(&content).expect("start next turn");
        } else {
            self.session
                .control
                .open_turn(&content, InputAuthor::Operator)
                .expect("open turn");
            self.opened = true;
        }
        self.current_turn
            .lock()
            .unwrap()
            .clone()
            .expect("Codex returned no turn ID")
    }

    pub fn finish(&self, turn: &str, expected: ProviderTurnStatus<'_>) {
        let deadline = Instant::now() + WAIT;
        loop {
            let event = self
                .notifications
                .recv_deadline(deadline)
                .unwrap_or_else(|error| {
                    panic!(
                        "attachment {} never saw terminal event for {turn}: {error}",
                        self.id()
                    )
                });
            if let Some(thread_id) = thread_of(&event) {
                assert_eq!(
                    thread_id,
                    self.id(),
                    "event leaked across pool attachments: {event}"
                );
            }
            if let Notification::TurnCompleted { status, .. } = Notification::parse(&event) {
                assert_eq!(
                    event["params"]["turn"]["id"].as_str(),
                    Some(turn),
                    "terminal event for wrong turn: {event}"
                );
                assert_eq!(status, expected, "turn ended unexpectedly: {event}");
                let mut active = self.current_turn.lock().unwrap();
                if active.as_deref() == Some(turn) {
                    *active = None;
                }
                return;
            }
        }
    }

    pub fn run(&mut self, text: &str) -> String {
        let turn = self.begin(text);
        self.finish(&turn, ProviderTurnStatus::Completed);
        turn
    }
}
