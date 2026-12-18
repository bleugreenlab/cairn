//! Standalone std-only child for the gateway's wire regression. Compiled by that
//! test rather than registered as a Cargo binary or requiring a scripting runtime.
use std::io::{BufRead, Write};

fn main() {
    let directory = std::path::PathBuf::from(std::env::args_os().nth(1).unwrap());
    let mut transcript = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("requests.jsonl"))
        .unwrap();
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line.unwrap();
        writeln!(transcript, "{line}").unwrap();
        transcript.flush().unwrap();
        if line.contains("\"notifications/initialized\"") {
            continue;
        }
        // rmcp's client emits numeric request ids. Fail closed if that changes;
        // this is a scripted test peer, not a general JSON-RPC implementation.
        let tail = line
            .split_once("\"id\":")
            .expect("numeric request id")
            .1
            .trim_start();
        let id: String = tail.chars().take_while(|c| c.is_ascii_digit()).collect();
        assert!(!id.is_empty(), "expected rmcp numeric request id: {line}");
        let response = if line.contains("\"server/discover\"") {
            format!(
                r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32602,"message":"use initialize"}}}}"#
            )
        } else {
            let file = if line.contains("\"initialize\"") {
                "initialize.json"
            } else if line.contains("\"tools/list\"") {
                "tools.json"
            } else {
                panic!("unexpected MCP request: {line}");
            };
            let result = std::fs::read_to_string(directory.join(file)).unwrap();
            format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{result}}}"#)
        };
        writeln!(stdout, "{response}").unwrap();
        stdout.flush().unwrap();
    }
}
