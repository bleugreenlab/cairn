use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use cairn_common::delivery::AGY_TOOL_RESULT_DELIVERY_BYTES;
use cairn_common::protocol::{CallbackRequest, CallbackResponse};
use cairn_common::read::{ReadBatchEnvelope, RunBatchEnvelope};
use serde_json::{json, Value};

pub const RUN_ID: &str = "agy-contract-run";
const HOME_URI: &str = "cairn://p/contract/1/1/builder";
const CREDENTIAL: &str = "agy-contract-placeholder";

pub type ImageAnswer =
    Arc<dyn Fn(&[Option<String>]) -> (String, Vec<cairn_common::read::ImageBlock>) + Send + Sync>;

#[derive(Default)]
struct Seen {
    requests: Vec<CallbackRequest>,
    results: Vec<String>,
    todos: Vec<String>,
    images: BTreeMap<String, ImageAnswer>,
}

pub struct CallbackStub {
    url: String,
    run_output: String,
    seen: Arc<Mutex<Seen>>,
}

impl CallbackStub {
    pub fn start() -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|error| error.to_string())?;
        let address = listener.local_addr().map_err(|error| error.to_string())?;
        let run_output = format!("STUB_STDOUT_{}", uuid::Uuid::new_v4().simple());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let (answers, output) = (Arc::clone(&seen), run_output.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (answers, output) = (Arc::clone(&answers), output.clone());
                std::thread::spawn(move || {
                    if let Err(error) = serve(stream, &answers, &output) {
                        eprintln!("agy_contract: stub callback: {error}");
                    }
                });
            }
        });
        Ok(Self {
            url: format!("http://{address}/api/mcp"),
            run_output,
            seen,
        })
    }

    // WHY: agy hands its own environment to a stdio server, so a suite started inside a
    // Cairn run would reach that run's live callback unless these are emptied.
    pub fn server_env(&self, residence: &std::path::Path) -> BTreeMap<String, String> {
        let mut env: BTreeMap<_, _> = [
            ("CAIRN_CALLBACK_SOCKET", ""),
            (cairn_common::auth::CLIENT_KEY_FILE_ENV, ""),
            ("CAIRN_CALLBACK_URL", self.url.as_str()),
            ("CAIRN_HOME_URI", HOME_URI),
            (cairn_common::auth::CALLBACK_CREDENTIAL_ENV, CREDENTIAL),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
        env.insert(
            "CAIRN_LOG_DIR".to_string(),
            residence.join("mcp-logs").to_string_lossy().into_owned(),
        );
        env
    }

    pub fn serve_image(&self, address: &str, answer: ImageAnswer) {
        let mut seen = self.seen.lock().unwrap();
        seen.images.insert(address.to_string(), answer);
    }

    pub fn run_output(&self) -> &str {
        &self.run_output
    }

    pub fn requests(&self) -> Vec<CallbackRequest> {
        self.seen.lock().unwrap().requests.clone()
    }

    pub fn last_result(&self) -> Option<String> {
        self.seen.lock().unwrap().results.last().cloned()
    }
}

#[test]
#[ignore = "requires CAIRN_AGY_CONTRACT_CAIRN_BIN pointing to a built cairn-cmd"]
fn mcp_child_logs_only_to_the_contract_residence() {
    use std::process::{Command, Stdio};

    let binary = std::env::var_os("CAIRN_AGY_CONTRACT_CAIRN_BIN").unwrap();
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("cairn-home");
    let residence = root.path().join("residence");
    std::fs::create_dir(&home).unwrap();
    std::fs::create_dir(&residence).unwrap();
    let marker = home.join("unchanged");
    std::fs::write(&marker, "planted").unwrap();
    let callback = CallbackStub::start().unwrap();
    let mut child = Command::new(binary)
        .arg("mcp")
        .env_clear()
        .env("HOME", &home)
        .env("CAIRN_HOME", &home)
        .env("CAIRN_RUN_ID", RUN_ID)
        .envs(callback.server_env(&residence))
        .current_dir(&residence)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    writeln!(
        input,
        "{}",
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18", "capabilities": {},
                "clientInfo": { "name": "agy-contract", "version": "1" }
            }
        })
    )
    .unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
    )
    .unwrap();
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(reply["result"]["serverInfo"].is_object(), "{reply}");
    assert_eq!(std::fs::read_dir(&home).unwrap().count(), 1);
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "planted");
    assert!(std::fs::read_dir(residence.join("mcp-logs"))
        .unwrap()
        .any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("cairn-cmd.")));
}

fn serve(mut stream: TcpStream, seen: &Mutex<Seen>, run_output: &str) -> Result<(), String> {
    let request = read_request(&stream)?;
    let (shown, result) = match image_read(&request, seen)? {
        Some(answered) => answered,
        None => answer(&request, &mut seen.lock().unwrap().todos, run_output)?,
    };
    {
        let mut seen = seen.lock().unwrap();
        seen.requests.push(request);
        seen.results.push(shown);
    }
    let body = serde_json::to_string(&CallbackResponse {
        result,
        ..Default::default()
    })
    .map_err(|error| error.to_string())?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .map_err(|error| error.to_string())
}

fn read_request(stream: &TcpStream) -> Result<CallbackRequest, String> {
    let mut reader = BufReader::new(stream);
    let mut length = 0usize;
    loop {
        let mut line = String::new();
        if reader
            .read_line(&mut line)
            .map_err(|error| error.to_string())?
            == 0
        {
            return Err("the request ended inside its headers".to_string());
        }
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value
                    .trim()
                    .parse()
                    .map_err(|error| format!("content-length: {error}"))?;
            }
        }
    }
    let mut body = vec![0; length];
    reader
        .read_exact(&mut body)
        .map_err(|error| error.to_string())?;
    serde_json::from_slice(&body).map_err(|error| format!("not a callback request: {error}"))
}

fn image_read(
    request: &CallbackRequest,
    seen: &Mutex<Seen>,
) -> Result<Option<(String, String)>, String> {
    let targets: Vec<(&str, Option<String>)> = request.payload["paths"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|path| match path.split_once("?region=") {
            Some((address, region)) => (address, Some(region.replace("%2C", ","))),
            None => (path, None),
        })
        .collect();
    let Some((address, _)) = targets.first() else {
        return Ok(None);
    };
    let Some(answer) = seen.lock().unwrap().images.get(*address).cloned() else {
        return Ok(None);
    };
    let regions: Vec<Option<String>> = targets
        .iter()
        .filter(|(target, _)| target == address)
        .map(|(_, region)| region.clone())
        .collect();
    let (text, images) = answer(&regions);
    let envelope = ReadBatchEnvelope {
        text: text.clone(),
        images,
        segments: Vec::new(),
        affordances: Vec::new(),
        bodies: None,
    };
    let encoded = serde_json::to_string(&envelope).map_err(|error| error.to_string())?;
    Ok(Some((text, encoded)))
}

fn answer(
    request: &CallbackRequest,
    todos: &mut Vec<String>,
    run_output: &str,
) -> Result<(String, String), String> {
    let encoded = |value: Result<String, serde_json::Error>| value.map_err(|e| e.to_string());
    match request.tool.as_str() {
        "read_batch" => {
            let paths: Vec<&str> = request.payload["paths"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let text = read_text(&paths, todos);
            let envelope = ReadBatchEnvelope {
                text: text.clone(),
                images: Vec::new(),
                segments: Vec::new(),
                affordances: Vec::new(),
                bodies: None,
            };
            Ok((text, encoded(serde_json::to_string(&envelope))?))
        }
        "run" => {
            let envelope = RunBatchEnvelope::text(run_output.to_string());
            Ok((
                run_output.to_string(),
                encoded(serde_json::to_string(&envelope))?,
            ))
        }
        "write" => {
            let mut applied = Vec::new();
            for (index, change) in request.payload["changes"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                let added = change["payload"]["todos"].as_array();
                todos.extend(
                    added
                        .into_iter()
                        .flatten()
                        .filter_map(|todo| todo["content"].as_str())
                        .map(str::to_string),
                );
                applied.push(json!({
                    "index": index,
                    "target": change["target"],
                    "mode": change["mode"],
                    "kind": "resource",
                    "summary": "applied",
                }));
            }
            let report = json!({ "applied": applied }).to_string();
            Ok((report.clone(), report))
        }
        other => Err(format!("the stub does not answer {other}")),
    }
}

fn read_text(paths: &[&str], todos: &[String]) -> String {
    let is_todos = |path: &str| path.ends_with("/todos");
    let paged = paths.iter().filter(|path| !is_todos(path)).count();
    let render = |fill: &mut dyn FnMut() -> String| {
        let mut text = String::new();
        for path in paths {
            text.push_str(&format!("=== {path} ===\n"));
            if is_todos(path) {
                for todo in todos {
                    text.push_str(&format!("- [x] {todo}\n"));
                }
                if todos.is_empty() {
                    text.push_str("No todos.\n");
                }
            } else {
                let joint = if path.contains('?') { '&' } else { '?' };
                text.push_str(&fill());
                text.push_str(&format!("\n[continue: {path}{joint}offset=40]\n"));
            }
        }
        if paged > 0 {
            text.push_str("Every key and example: cairn://help?kind=help\n");
        }
        text
    };
    let room = AGY_TOOL_RESULT_DELIVERY_BYTES.saturating_sub(render(&mut String::new).len());
    let mut left = room;
    let mut pages = paged;
    render(&mut || {
        let share = left / pages;
        left -= share;
        pages -= 1;
        filler(share)
    })
}

fn filler(bytes: usize) -> String {
    "This line is stub text of a fixed width.\n"
        .chars()
        .cycle()
        .take(bytes)
        .collect()
}

#[test]
fn stub_callback_answers_cairns_wire() {
    let stub = CallbackStub::start().unwrap();
    let post = |tool: &str, payload: Value| -> CallbackResponse {
        let body = serde_json::to_string(&CallbackRequest {
            tool: tool.to_string(),
            payload,
            ..Default::default()
        })
        .unwrap();
        let address = stub.url.strip_prefix("http://").unwrap();
        let (address, _) = address.split_once('/').unwrap();
        let mut stream = TcpStream::connect(address).unwrap();
        write!(
            stream,
            "POST /api/mcp HTTP/1.1\r\nhost: {address}\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        let (head, body) = reply.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
        serde_json::from_str(body).unwrap()
    };
    let read = |paths: Value| -> String {
        let response = post("read_batch", json!({ "paths": paths }));
        serde_json::from_str::<ReadBatchEnvelope>(&response.result)
            .unwrap()
            .text
    };

    let first = read(json!([
        "cairn://help",
        "cairn://skills",
        format!("{HOME_URI}/todos")
    ]));
    assert_eq!(first.len(), AGY_TOOL_RESULT_DELIVERY_BYTES);
    assert!(first.contains("[continue: cairn://help?offset=40]"));
    assert!(first.contains("[continue: cairn://skills?offset=40]"));
    assert!(first.contains("No todos."));
    assert_eq!(stub.last_result().as_deref(), Some(first.as_str()));
    assert_eq!(
        read(json!(["cairn://help?kind=help"])).len(),
        AGY_TOOL_RESULT_DELIVERY_BYTES
    );

    let ran = post(
        "run",
        json!({ "commands": [{ "command": "printf hello" }] }),
    );
    let ran: RunBatchEnvelope = serde_json::from_str(&ran.result).unwrap();
    assert_eq!(ran.text, stub.run_output());

    let wrote = post(
        "write",
        json!({ "changes": [{ "target": "cairn:~/todos", "mode": "append",
            "payload": { "todos": [{ "content": "remember me" }] } }] }),
    );
    assert!(!cairn_common::delivery::change_result_text(&wrote.result).is_error);
    assert!(read(json!([format!("{HOME_URI}/todos")])).contains("remember me"));
    assert_eq!(stub.requests().len(), 5);
}
