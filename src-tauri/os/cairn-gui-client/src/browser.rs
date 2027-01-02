use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cairn_common::desktop_protocol::{
    BrowserCommand, BROWSER_COMMAND_EVENT, BROWSER_NETWORK_REPORT, REMOTE_BROWSER_REPORT,
};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

use crate::bridge::{LinkReport, LinkState};
use crate::{GuiClient, GuiSocket};

// WHY: the runner pings every ten seconds, so this much silence is a dead link.
const SILENCE_LIMIT: Duration = Duration::from_secs(35);
const RECONNECT_MIN: Duration = Duration::from_secs(2);
const RECONNECT_MAX: Duration = Duration::from_secs(60);
const REPORT_PATIENCE: Duration = Duration::from_secs(30);
const NOT_ATTACHED: &str = "the other machine is not connected";

pub trait BrowserHost: Send + Sync {
    fn linked(&self, reports: BrowserReports);
    fn apply(&self, command: BrowserCommand);
}

type Answer = Result<Value, String>;

struct Report {
    command: &'static str,
    args: Value,
    answer: oneshot::Sender<Answer>,
}

#[derive(Clone)]
pub struct BrowserReports {
    client: Arc<GuiClient>,
    attached: Arc<AtomicBool>,
    ordered: mpsc::UnboundedSender<Report>,
}

impl BrowserReports {
    // WHY: a load's start has to arrive before the answer that follows it, or a read samples the page
    // as already loaded. Captures are large and answer nothing, so they do not hold that line up.
    pub fn send(&self, command: &'static str, args: Value) -> oneshot::Receiver<Answer> {
        let (answer, received) = oneshot::channel();
        let report = Report {
            command,
            args,
            answer,
        };
        if command == BROWSER_NETWORK_REPORT {
            let (client, attached) = (self.client.clone(), self.attached.clone());
            cairn_common::task::spawn(async move { deliver(&client, &attached, report).await });
        } else {
            let _ = self.ordered.send(report);
        }
        received
    }
}

async fn deliver(client: &GuiClient, attached: &AtomicBool, report: Report) {
    let Report {
        command,
        args,
        answer,
    } = report;
    let outcome = if attached.load(Ordering::SeqCst) {
        tokio::time::timeout(REPORT_PATIENCE, post(client, command, args))
            .await
            .unwrap_or_else(|_| Err("the other machine did not answer in time".into()))
    } else {
        Err(NOT_ATTACHED.into())
    };
    let _ = answer.send(outcome);
}

async fn post(client: &GuiClient, command: &str, args: Value) -> Answer {
    let reply = client
        .ask(
            REMOTE_BROWSER_REPORT,
            &json!({ "command": command, "args": args }),
        )
        .await
        .map_err(|error| error.to_string())?;
    let body: Value = serde_json::from_slice(&reply.body).unwrap_or_default();
    if reply.status == 200 {
        return Ok(body);
    }
    Err(body["error"].as_str().map_or_else(
        || format!("the other machine refused this ({})", reply.status),
        str::to_owned,
    ))
}

pub struct BrowserLink {
    tasks: [JoinHandle<()>; 2],
}

impl BrowserLink {
    pub fn start(client: Arc<GuiClient>, host: Arc<dyn BrowserHost>) -> Self {
        let attached = Arc::new(AtomicBool::new(false));
        let (ordered, mut reports) = mpsc::unbounded_channel();
        host.linked(BrowserReports {
            client: client.clone(),
            attached: attached.clone(),
            ordered,
        });
        let (sender, sending) = (client.clone(), attached.clone());
        let reporting = cairn_common::task::spawn(async move {
            while let Some(report) = reports.recv().await {
                deliver(&sender, &sending, report).await;
            }
        });
        let attending = cairn_common::task::spawn(attend(client, host, attached));
        Self {
            tasks: [reporting, attending],
        }
    }
}

impl Drop for BrowserLink {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn attend(client: Arc<GuiClient>, host: Arc<dyn BrowserHost>, attached: Arc<AtomicBool>) {
    let mut pause = RECONNECT_MIN;
    loop {
        match client.browser_commands().await {
            Ok(socket) => {
                pause = RECONNECT_MIN;
                attached.store(true, Ordering::SeqCst);
                relay(socket, &*host).await;
                attached.store(false, Ordering::SeqCst);
            }
            Err(error) if LinkReport::from(&error).state == LinkState::Revoked => return,
            Err(_) => {}
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(RECONNECT_MAX);
    }
}

// WHY: a hold whose end never arrives would keep a hidden page drawing for as long as it lives.
struct Held<'a> {
    host: &'a dyn BrowserHost,
    pages: Vec<String>,
}

impl Held<'_> {
    fn apply(&mut self, command: BrowserCommand) {
        match &command {
            BrowserCommand::BeginRenderPriming { id } => self.pages.push(id.clone()),
            BrowserCommand::EndRenderPriming { id } => {
                let Some(at) = self.pages.iter().position(|page| page == id) else {
                    return;
                };
                self.pages.swap_remove(at);
            }
            _ => {}
        }
        self.host.apply(command);
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        for id in self.pages.drain(..) {
            self.host.apply(BrowserCommand::EndRenderPriming { id });
        }
    }
}

fn command_in(text: &str) -> Option<BrowserCommand> {
    #[derive(Deserialize)]
    struct Frame {
        event: String,
        payload: Payload,
    }
    #[derive(Deserialize)]
    struct Payload {
        command: BrowserCommand,
    }
    serde_json::from_str::<Frame>(text)
        .ok()
        .filter(|frame| frame.event == BROWSER_COMMAND_EVENT)
        .map(|frame| frame.payload.command)
}

async fn relay(mut socket: GuiSocket, host: &dyn BrowserHost) {
    let mut held = Held {
        host,
        pages: Vec::new(),
    };
    while let Ok(Some(Ok(message))) = tokio::time::timeout(SILENCE_LIMIT, socket.next()).await {
        match message {
            Message::Text(text) => {
                if let Some(command) = command_in(text.as_str()) {
                    held.apply(command);
                }
            }
            Message::Ping(payload) => {
                if socket.send(Message::Pong(payload)).await.is_err() {
                    return;
                }
            }
            Message::Close(_) => return,
            _ => {}
        }
    }
}
