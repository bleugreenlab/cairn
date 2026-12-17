//! `--client-key-file` and `CAIRN_CLIENT_KEY_FILE`, through the real binary.
//!
//! An enrolled outside agent names the file its client key is in; only that
//! path travels. The key is read from the file and presented as the bearer of
//! the callback, it never appears in the spawned process's arguments or
//! environment, and a process inside a run is refused instead of served as
//! the client.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

const KEY: &str = "cak-0123456789abcdef0123456789abcdef0123456789abcdef";

fn key_file(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "cairn-client-key-test-{}-{name}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("dig.key");
    std::fs::write(&path, format!("{KEY}\n")).unwrap();
    path
}

/// Accept connections until one carries an HTTP request (the CLI first probes
/// that the callback answers by connecting and hanging up), and return that
/// request's head, answering with an empty callback result so the CLI exits.
fn capture_one(listener: TcpListener) -> Receiver<String> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || loop {
        let (stream, _) = listener.accept().unwrap();
        if let Some(head) = answer(stream) {
            let _ = sender.send(head);
            return;
        }
    });
    receiver
}

/// The request the CLI made, which it has already sent by the time it exits.
/// A CLI that exited without calling (a refused flag, a binary that is not
/// this tree's) fails here with its own stderr, rather than leaving the
/// accept loop to wait out the test runner's timeout.
fn request_from(captured: &Receiver<String>, output: &Output, context: &str) -> String {
    captured
        .recv_timeout(Duration::from_secs(5))
        .unwrap_or_else(|_| {
            panic!(
                "{context}: {} exited {} without calling the callback\nstderr: {}",
                env!("CARGO_BIN_EXE_cairn-cmd"),
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )
        })
}

fn answer(stream: std::net::TcpStream) -> Option<String> {
    {
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut head = String::new();
        let mut length = 0usize;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).is_err() {
                return None;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap_or(0);
            }
            if line == "\r\n" || line.is_empty() {
                break;
            }
            head.push_str(&line);
        }
        if head.is_empty() {
            return None;
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let answer = r#"{"result":"{\"content\":\"ok\"}"}"#;
        let mut stream = stream;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
            answer.len()
        )
        .unwrap();
        Some(head)
    }
}

fn cairn() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cairn-cmd"));
    command
        .env_remove("CAIRN_RUN_ID")
        .env_remove("CAIRN_MCP_SECRET")
        .env_remove("CAIRN_CALLBACK_SOCKET")
        .env_remove("CAIRN_CLIENT_KEY_FILE")
        .env(
            "CAIRN_HOME",
            std::env::temp_dir().join("cairn-client-key-test-home"),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn assert_key_never_travels(command: &Command) {
    assert!(
        command
            .get_args()
            .all(|arg| !arg.to_string_lossy().contains(KEY)),
        "the key is never an argument"
    );
    assert!(
        command
            .get_envs()
            .all(|(_, value)| value.is_none_or(|value| !value.to_string_lossy().contains(KEY))),
        "the key is never in the environment"
    );
}

#[test]
fn the_flag_and_the_variable_present_the_key_from_the_file() {
    for via_flag in [true, false] {
        let path = key_file(if via_flag { "flag" } else { "env" });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/api/mcp", listener.local_addr().unwrap());
        let captured = capture_one(listener);

        let mut command = cairn();
        command.env("CAIRN_CALLBACK_URL", &url);
        if via_flag {
            command.arg("--client-key-file").arg(&path);
        } else {
            command.env("CAIRN_CLIENT_KEY_FILE", &path);
        }
        command.args(["read", "cairn://help"]);
        assert_key_never_travels(&command);
        let output = command.output().unwrap();
        let head = request_from(&captured, &output, &format!("via_flag={via_flag}"));
        assert!(
            head.to_ascii_lowercase()
                .contains(&format!("authorization: bearer {KEY}")),
            "via_flag={via_flag}: {head}\nstderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn a_process_in_a_run_is_refused_its_client_key() {
    let path = key_file("run");
    // Something answers, so what refuses the call is the key, not reach.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/api/mcp", listener.local_addr().unwrap());
    let _answering = capture_one(listener);
    let output = cairn()
        .env("CAIRN_RUN_ID", "run-1")
        .env("CAIRN_CALLBACK_URL", &url)
        .arg("--client-key-file")
        .arg(&path)
        .args(["read", "cairn://help"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("a client key is never used inside a run"),
        "{stderr}"
    );
}
