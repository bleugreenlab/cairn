//! Standalone std-only MCP stdio server for the gateway's connection-repair
//! tests. Compiled by those tests rather than registered as a Cargo binary or
//! requiring a scripting runtime.
//!
//! Every request it reads is appended to `requests.jsonl` in the directory
//! named by its first argument, prefixed with its pid, so a test can tell which
//! process received what. When that directory holds an `exit_after_call` file
//! at startup, the server answers its first `tools/call`, removes the file,
//! writes a line to stderr, and exits with code 3. Removing the file makes the
//! exit one-shot: a process respawned after it stays up, so a test can assert
//! that the repaired connection is live without racing a second exit.
use std::io::{BufRead, Write};

fn main() {
    let directory = std::path::PathBuf::from(std::env::args_os().nth(1).unwrap());
    let exit_after_call = directory.join("exit_after_call").exists();
    let pid = std::process::id();
    let mut transcript = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("requests.jsonl"))
        .unwrap();
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    eprintln!("exiting-mcp {pid} ready");
    for line in stdin.lock().lines() {
        let line = line.unwrap();
        writeln!(transcript, "{pid}\t{line}").unwrap();
        transcript.flush().unwrap();
        if !line.contains("\"id\":") {
            // A notification: nothing to answer.
            continue;
        }
        let tail = line.split_once("\"id\":").unwrap().1.trim_start();
        let id: String = tail.chars().take_while(|c| c.is_ascii_digit()).collect();
        assert!(!id.is_empty(), "expected rmcp numeric request id: {line}");
        let reply = if line.contains("\"initialize\"") {
            r#""result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"exiting","version":"1.0.0"}}"#.to_string()
        } else if line.contains("\"tools/list\"") {
            r#""result":{"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}"#.to_string()
        } else if line.contains("\"tools/call\"") {
            format!(
                r#""result":{{"content":[{{"type":"text","text":"handled by {pid}"}}],"isError":false}}"#
            )
        } else {
            r#""error":{"code":-32601,"message":"Method not found"}"#.to_string()
        };
        writeln!(stdout, r#"{{"jsonrpc":"2.0","id":{id},{reply}}}"#).unwrap();
        stdout.flush().unwrap();
        if exit_after_call && line.contains("\"tools/call\"") {
            std::fs::remove_file(directory.join("exit_after_call")).unwrap();
            eprintln!("exiting-mcp {pid}: exiting after one call");
            std::process::exit(3);
        }
    }
}
