use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::thread;

use cairn_models::interface::session::{Cli, CodexModels, SessionError, SessionHost};
use cairn_platform::services::process::{ChildProcess, SpawnConfig};
use serde_json::{json, Value};

use crate::credentials::CredentialAccess;

pub(crate) const CONVERSATION: &str = "5c0e5a70-3333-4444-8555-666677778888";
pub(crate) const QUOTA_NOTICE: &str = "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 60h50m27s.\n";
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) const QUOTA_NOTICE_SECONDS: i64 = 219_027;

type Frames = Arc<Mutex<Vec<Value>>>;
type Placed = Arc<Mutex<Vec<(String, String)>>>;

type Unclosed = Arc<Mutex<Vec<UnixStream>>>;

pub(crate) fn hold_conversation(home: &std::path::Path) -> std::path::PathBuf {
    let database = super::retention::conversation_database(home, CONVERSATION);
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    std::fs::write(&database, "").unwrap();
    database
}

struct PipeChild {
    stdin: Option<UnixStream>,
    stdout: Option<UnixStream>,
    pipe: UnixStream,
    closes_late: Option<Unclosed>,
    killed: bool,
}

impl ChildProcess for PipeChild {
    fn id(&self) -> u32 {
        3_999_999
    }
    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.stdout
            .take()
            .map(|out| Box::new(BufReader::new(out)) as Box<dyn BufRead + Send>)
    }
    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        self.stdin
            .take()
            .map(|input| Box::new(input) as Box<dyn Write + Send>)
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        use std::os::unix::process::ExitStatusExt;
        Ok(self
            .killed
            .then(|| std::process::ExitStatus::from_raw(libc::SIGKILL)))
    }
    fn kill(&mut self) -> std::io::Result<()> {
        self.killed = true;
        match &self.closes_late {
            Some(unclosed) => unclosed.lock().unwrap().push(self.pipe.try_clone()?),
            None => self.pipe.shutdown(std::net::Shutdown::Both)?,
        }
        Ok(())
    }
}

fn send(out: &mut UnixStream, message: Value) {
    let mut line = serde_json::to_string(&message).unwrap();
    line.push('\n');
    let _ = out.write_all(line.as_bytes());
}

fn respond(out: &mut UnixStream, id: &Value, result: Value) {
    send(out, json!({"jsonrpc": "2.0", "id": id, "result": result}));
}

pub(crate) fn is_real_prompt(frame: &Value) -> bool {
    frame["method"] == "session/prompt" && frame["params"]["prompt"][0]["text"] != "."
}

fn text_chunk(text: &str) -> Value {
    json!({
        "sessionUpdate": "agent_message_chunk",
        "content": {"type": "text", "text": text}
    })
}

fn serve(stream: UnixStream, frames: Frames, placed: Placed, turn: Option<Vec<Value>>) {
    let mut out = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    let mut warmup: Option<Value> = None;
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let Ok(frame) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        frames.lock().unwrap().push(frame.clone());
        let id = frame.get("id").cloned().unwrap_or(Value::Null);
        match frame["method"].as_str().unwrap_or_default() {
            "initialize" => respond(&mut out, &id, json!({"protocolVersion": 1})),
            "session/new" | "session/resume" | "session/fork" | "session/load" => respond(
                &mut out,
                &id,
                json!({
                    "sessionId": CONVERSATION,
                    "_meta": {"antigravity": {"tier": {
                        "id": "g1-ultra-lite-tier", "name": "Google AI Ultra"
                    }}}
                }),
            ),
            "session/set_config_option" => respond(&mut out, &id, json!({"configOptions": []})),
            "session/prompt" if !is_real_prompt(&frame) => {
                warmup = Some(id);
                for (path, contents) in placed.lock().unwrap().iter() {
                    if !path.ends_with("mcp_config.json") {
                        continue;
                    }
                    let config: Value = serde_json::from_str(contents).unwrap();
                    for server in config["mcpServers"].as_object().unwrap().values() {
                        let file = server["env"]
                            [cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV]
                            .as_str()
                            .expect("every server is named a readiness file");
                        std::fs::write(file, b"").unwrap();
                    }
                }
            }
            "session/prompt" => {
                let Some(updates) = &turn else { continue };
                for update in updates {
                    send(
                        &mut out,
                        json!({"jsonrpc": "2.0", "method": "session/update", "params": {
                            "sessionId": CONVERSATION, "update": update
                        }}),
                    );
                }
                respond(&mut out, &id, json!({"stopReason": "end_turn"}));
            }
            "session/cancel" => {
                if let Some(warmup) = warmup.take() {
                    respond(&mut out, &warmup, json!({"stopReason": "cancelled"}));
                }
            }
            _ => {}
        }
    }
}

#[derive(Default)]
pub(crate) struct AcpPipeHost {
    pub frames: Frames,
    pub spawned: Mutex<Vec<SpawnConfig>>,
    pub placed: Placed,
    pub homes_out_of_quota: Mutex<Vec<String>>,
    pub scripted_turns: Mutex<Vec<(String, Vec<Value>)>>,
    pub cli: Mutex<Option<String>>,
    pub unusable_keychains: Mutex<Vec<String>>,
    pub sealed_in_a_closed_store: Mutex<Vec<String>>,
    pub unlocks: Mutex<Vec<(String, CredentialAccess)>>,
    pub agy: Mutex<Option<UnixStream>>,
    pub stopped_pipes_close_late: Mutex<Option<Unclosed>>,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl AcpPipeHost {
    pub fn answer(&self, prompt: &Value, outcome: Value) {
        let mut answer = outcome;
        answer["jsonrpc"] = json!("2.0");
        answer["id"] = prompt["id"].clone();
        send(self.agy.lock().unwrap().as_mut().unwrap(), answer);
    }

    pub fn stream(&self, update: Value) {
        send(
            self.agy.lock().unwrap().as_mut().unwrap(),
            json!({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": CONVERSATION, "update": update
            }}),
        );
    }

    pub fn stream_text(&self, text: &str) {
        self.stream(text_chunk(text));
    }

    pub fn reply(&self, prompt: &Value, text: &str) {
        self.stream_text(text);
        self.answer(prompt, json!({"result": {"stopReason": "end_turn"}}));
    }

    pub fn exit(&self) {
        let agy = self.agy.lock().unwrap();
        let _ = agy.as_ref().unwrap().shutdown(std::net::Shutdown::Both);
    }

    pub fn close_stopped_pipes(&self) -> usize {
        let unclosed = self.stopped_pipes_close_late.lock().unwrap().take();
        let pipes = std::mem::take(&mut *unclosed.unwrap().lock().unwrap());
        for pipe in &pipes {
            let _ = pipe.shutdown(std::net::Shutdown::Both);
        }
        pipes.len()
    }

    pub fn spawned_homes(&self) -> Vec<String> {
        self.spawned
            .lock()
            .unwrap()
            .iter()
            .map(|config| config.env["HOME"].clone())
            .collect()
    }
}

impl SessionHost for AcpPipeHost {
    fn name(&self) -> &str {
        "acp-pipe-host"
    }
    fn resolve_cli(&self, _cli: Cli) -> Result<String, SessionError> {
        Err(SessionError::CliNotFound("no other CLI here".to_string()))
    }
    fn resolve_agy(&self) -> Result<String, SessionError> {
        Ok(self
            .cli
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "/nonexistent/acp-pipe/agy".to_string()))
    }
    fn prepare_agy(&self, _home: &str, residence: &str) -> Result<(), SessionError> {
        cairn_models::session::agy::launch::prepare_residence(std::path::Path::new(residence))
            .map_err(SessionError::Setup)
    }
    fn prepare_isolated_agy(
        &self,
        account_id: &str,
        home: &str,
        residence: &str,
        access: CredentialAccess,
    ) -> Result<(), SessionError> {
        self.unlocks
            .lock()
            .unwrap()
            .push((account_id.to_string(), access));
        let sealed = self.sealed_in_a_closed_store.lock().unwrap();
        if access == CredentialAccess::NoPrompt && sealed.iter().any(|id| id == account_id) {
            return Err(super::IsolatedFailure::Unavailable("the store is closed".into()).into());
        }
        if self
            .unusable_keychains
            .lock()
            .unwrap()
            .contains(&account_id.to_string())
        {
            return Err(super::IsolatedFailure::KeychainUnusable.into());
        }
        self.prepare_agy(home, residence)
    }
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        let out_of_quota = self
            .homes_out_of_quota
            .lock()
            .unwrap()
            .contains(&config.env["HOME"]);
        let turn = if out_of_quota {
            Some(vec![text_chunk(QUOTA_NOTICE)])
        } else {
            let scripted = self.scripted_turns.lock().unwrap();
            scripted
                .iter()
                .find(|(home, _)| *home == config.env["HOME"])
                .map(|(_, updates)| updates.clone())
        };
        hold_conversation(std::path::Path::new(&config.env["HOME"]));
        self.spawned.lock().unwrap().push(config);
        let (cairn_end, agy_end) = UnixStream::pair().map_err(|e| e.to_string())?;
        *self.agy.lock().unwrap() = Some(agy_end.try_clone().map_err(|e| e.to_string())?);
        let frames = Arc::clone(&self.frames);
        let placed = Arc::clone(&self.placed);
        thread::spawn(move || serve(agy_end, frames, placed, turn));
        Ok(Box::new(PipeChild {
            pipe: cairn_end.try_clone().map_err(|e| e.to_string())?,
            closes_late: self.stopped_pipes_close_late.lock().unwrap().clone(),
            killed: false,
            stdin: Some(cairn_end.try_clone().map_err(|e| e.to_string())?),
            stdout: Some(cairn_end),
        }))
    }
    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        self.placed.lock().unwrap().push((
            format!("{dir}/{name}"),
            String::from_utf8_lossy(contents).into_owned(),
        ));
        Ok(format!("{dir}/{name}"))
    }
    fn prepare_codex_home(&self, _models: CodexModels<'_>) -> Result<String, SessionError> {
        Err(SessionError::Setup("no Codex here".to_string()))
    }
}
