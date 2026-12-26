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

// WHY: the CLI first probes reachability by connecting and hanging up, so accept until a connection
// carries a request.
fn capture_one(listener: TcpListener) -> Receiver<String> {
    capture_reply(listener, r#"{"result":"{\"content\":\"ok\"}"}"#)
}

fn capture_reply(listener: TcpListener, reply: &'static str) -> Receiver<String> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || loop {
        let (stream, _) = listener.accept().unwrap();
        if let Some(head) = answer(stream, reply) {
            let _ = sender.send(head);
            return;
        }
    });
    receiver
}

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

fn answer(stream: std::net::TcpStream, answer: &str) -> Option<String> {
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
        let mut stream = stream;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
            answer.len()
        )
        .unwrap();
        Some(format!("{head}\n{}", String::from_utf8_lossy(&body)))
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

#[test]
fn stdio_mcp_refuses_a_client_key_before_connecting_to_a_run() {
    let path = key_file("mcp-in-run");
    for marker in ["CAIRN_RUN_ID", "CAIRN_CALLBACK_SOCKET"] {
        let output = cairn()
            .env(marker, "a-run-marker")
            .args(["mcp", "--client-key-file"])
            .arg(&path)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{marker}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("a client key is never used inside a run"),
            "{marker}: {:?}",
            output.stderr
        );
    }
}

#[test]
fn enrollment_commands_refuse_both_run_markers_before_contacting_the_runner() {
    for marker in ["CAIRN_RUN_ID", "CAIRN_CALLBACK_SOCKET"] {
        for operation in ["install", "uninstall"] {
            let output = cairn()
                .env(marker, "a-run-marker")
                .args(["mcp", operation, "codex"])
                .output()
                .unwrap();
            assert!(!output.status.success(), "{operation} with {marker}");
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("MCP enrollment cannot run inside a Cairn run"),
                "{operation} with {marker}: {:?}",
                output.stderr
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn operator_enrollment_ignores_the_callback_override() {
    use cairn_common::auth::{OPERATOR_SECRET_FILE, OPERATOR_TOKEN_HEADER, SECRET_LEN};

    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join(OPERATOR_SECRET_FILE), [0x52; SECRET_LEN]).unwrap();
    let operator_token = cairn_common::auth::load_operator_token_from(home.path()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let runner_port = listener.local_addr().unwrap().port();
    let captured = capture_reply(listener, "null");
    let callback = TcpListener::bind("127.0.0.1:0").unwrap();

    let output = cairn()
        .env("CAIRN_HOME", home.path())
        .env("HOME", home.path())
        .env("CODEX_HOME", home.path().join("codex"))
        .env("CAIRN_RUNNER_PORT", runner_port.to_string())
        .env(
            "CAIRN_CALLBACK_URL",
            format!("http://{}/api/mcp", callback.local_addr().unwrap()),
        )
        .args(["mcp", "uninstall", "codex"])
        .output()
        .unwrap();
    let request = request_from(&captured, &output, "operator invoke");
    assert!(request.starts_with("POST /api/invoke "));
    assert!(request.contains(&format!("{OPERATOR_TOKEN_HEADER}: {operator_token}")));
    assert!(request.contains("\"command\":\"uninstall_local_mcp_client\""));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    callback.set_nonblocking(true).unwrap();
    assert_eq!(
        callback.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
