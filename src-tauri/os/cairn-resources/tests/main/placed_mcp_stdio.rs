use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME;
use cairn_core::config::mcp_servers::{FleetLaunchMark, McpServerConfig};
use cairn_core::internal::gateway::{
    McpCallOutcome, McpConnectionState, McpConnectionStatus, McpGateway, McpLastRun,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::{broker, BrokeredMcpConfig};
use cairn_fleet::lease_residency::LeaseResidency;
use cairn_mcp::mcp_gateway::{RmcpGateway, StdioHost};

use crate::attached_executor::{attached_orchestrator, unattached_orchestrator};

const SERVER: &str = "probe";
const ANSWER_BYTES: usize = 3_000_000;

const SCRIPT: &str = r#"
echo $$ >> "$1/started"
echo "probe ready" >&2
answer() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$1"; }
text() { answer "{\"content\":[{\"type\":\"text\",\"text\":\"$1\"}],\"isError\":false}"; }
while IFS= read -r line; do
  id=${line#*'"id":'}
  [ "$id" = "$line" ] && continue
  id=${id%%[,\}]*}
  case "$line" in
    *'"initialize"'*) answer '{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"probe","version":"1.0.0"}}' ;;
    *'"name":"where"'*) text "$$ $(pwd -P)" ;;
    *'"name":"token"'*) text "length ${#TOKEN} value $TOKEN" ;;
    *'"name":"large"'*) text "$(head -c "$2" /dev/zero | tr '\0' x)" ;;
    *'"name":"exit"'*) text bye; echo "probe leaving" >&2; exit 3 ;;
    *'"name":"kill"'*) text bye; kill -9 $$ ;;
    *) printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"Method not found"}}\n' "$id" ;;
  esac
done
"#;

struct NoOwnAccount(Orchestrator);

struct ReadsLittle(NoOwnAccount);

impl StdioHost for ReadsLittle {
    fn may_start_in_own_account(&self) -> bool {
        self.0.may_start_in_own_account()
    }

    fn residency(&self) -> Arc<dyn LeaseResidency> {
        self.0.residency()
    }

    // WHY: under one full read of the server's pipe, so its first large chunk always exceeds it.
    fn unread_output_limit(&self) -> usize {
        4096
    }
}

impl StdioHost for NoOwnAccount {
    fn may_start_in_own_account(&self) -> bool {
        false
    }

    fn residency(&self) -> Arc<dyn LeaseResidency> {
        self.0.residency_ports().clone()
    }
}

fn gateway(orch: &Orchestrator) -> RmcpGateway {
    RmcpGateway::new(Arc::new(NoOwnAccount(orch.clone())))
}

fn advertise_support(orch: &Orchestrator, supported: bool) {
    use cairn_core::internal::fleet::TestsFleetInternal;
    orch.fleet.advertise_capabilities_for_test(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        |capabilities| capabilities.external_program_residents = supported,
    );
}

async fn supported_orchestrator() -> (Orchestrator, tempfile::TempDir) {
    let (orch, config) = attached_orchestrator().await;
    advertise_support(&orch, true);
    (orch, config)
}

fn probe_config(marks: &Path, change: serde_json::Value) -> McpServerConfig {
    // WHY: a file, because Cairn expands `${...}` in args and the script uses the shell's own.
    let script = marks.join("probe.sh");
    std::fs::write(&script, SCRIPT).unwrap();
    let mut config = serde_json::json!({
        "command": "/bin/sh",
        "args": [script, marks, ANSWER_BYTES.to_string()],
    });
    config
        .as_object_mut()
        .unwrap()
        .extend(change.as_object().unwrap().clone());
    serde_json::from_value(config).unwrap()
}

async fn server(
    marks: &Path,
    change: serde_json::Value,
    secrets: HashMap<String, String>,
) -> BrokeredMcpConfig {
    brokered(&probe_config(marks, change), &secrets).await
}

async fn brokered(
    config: &McpServerConfig,
    secrets: &HashMap<String, String>,
) -> BrokeredMcpConfig {
    broker::mcp_server(SERVER, config, secrets, "placement test")
        .await
        .unwrap()
}

async fn call(
    gateway: &RmcpGateway,
    session: &str,
    config: &BrokeredMcpConfig,
    tool: &str,
) -> Result<String, String> {
    match gateway
        .call_tool_once(
            session,
            SERVER,
            config,
            tool,
            serde_json::json!({}),
            None,
            None,
            Some(60_000),
            None,
            None,
        )
        .await?
    {
        McpCallOutcome::Complete(result) => Ok(result.text),
        _ => Err("expected a complete outcome".to_string()),
    }
}

fn starts(marks: &Path) -> usize {
    std::fs::read_to_string(marks.join("started"))
        .unwrap_or_default()
        .lines()
        .count()
}

async fn status_when(
    gateway: &RmcpGateway,
    session: &str,
    accept: impl Fn(&McpConnectionStatus) -> bool,
) -> McpConnectionStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = gateway.connection_status(session, SERVER).unwrap();
        if accept(&status) {
            return status;
        }
        assert!(Instant::now() < deadline, "{status:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn exit_status(status: &McpConnectionStatus) -> &str {
    status
        .last_exit
        .as_ref()
        .map_or("", |exit| exit.status.as_str())
}

#[tokio::test]
async fn a_placed_server_answers_from_its_machine_and_restarts() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_placed_server_answers_from_its_machine_and_restarts",
    ) {
        return;
    }
    let (orch, _config) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let workdir = tempfile::tempdir().unwrap();
    let workdir = workdir.path().canonicalize().unwrap();
    let config = server(
        marks.path(),
        serde_json::json!({"cwd": workdir, "executor": {"name": LOCAL_EXECUTOR_NAME}}),
        HashMap::new(),
    )
    .await;
    let gateway = gateway(&orch);

    let first = call(&gateway, "s", &config, "where").await.unwrap();
    let again = call(&gateway, "s", &config, "where").await.unwrap();
    assert_eq!(first, again, "one process serves the session");
    assert!(first.ends_with(workdir.to_str().unwrap()), "{first}");
    let other = call(&gateway, "other", &config, "where").await.unwrap();
    assert_ne!(first, other, "each session has its own process");

    let status = gateway.connection_status("s", SERVER).unwrap();
    assert_eq!(status.state, McpConnectionState::Connected);
    assert_eq!(status.machine.as_deref(), Some(LOCAL_EXECUTOR_NAME));
    assert_eq!(
        gateway.last_run(SERVER, config.resolved_for_connect()),
        Some(McpLastRun::On(LOCAL_EXECUTOR_NAME.into()))
    );
    assert_eq!(
        gateway.last_run("another", config.resolved_for_connect()),
        Some(McpLastRun::NotSinceStart)
    );

    assert!(gateway.restart_connection("s", SERVER).await.unwrap());
    let stopped = status_when(&gateway, "s", |status| {
        exit_status(status).contains("stopped by Cairn")
    })
    .await;
    assert!(
        exit_status(&stopped).starts_with("restarted on request; the server process"),
        "{stopped:?}"
    );
    let fresh = call(&gateway, "s", &config, "where").await.unwrap();
    assert_ne!(first, fresh);
    assert_eq!(starts(marks.path()), 3);
    gateway.close_session("s").await;
    gateway.close_session("other").await;
}

#[tokio::test]
async fn a_placed_servers_exit_is_reported_and_the_next_call_reconnects() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_placed_servers_exit_is_reported_and_the_next_call_reconnects",
    ) {
        return;
    }
    let (orch, _config) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let config = server(marks.path(), serde_json::json!({}), HashMap::new()).await;
    let gateway = gateway(&orch);

    for (tool, expected) in [
        ("exit", "the server process exited with code 3"),
        ("kill", "the server process killed by signal 9 (SIGKILL)"),
    ] {
        assert_eq!(call(&gateway, "s", &config, tool).await.unwrap(), "bye");
        let closed = status_when(&gateway, "s", |status| {
            status.state == McpConnectionState::Closed
                && !exit_status(status).contains("still running")
        })
        .await;
        assert_eq!(exit_status(&closed), expected);
        if tool == "exit" {
            let tail = &closed.last_exit.unwrap().stderr_tail;
            assert!(tail.iter().any(|line| line == "probe leaving"), "{tail:?}");
        }
    }
    call(&gateway, "s", &config, "where").await.unwrap();
    assert_eq!(starts(marks.path()), 3);
    gateway.close_session("s").await;
}

fn files_holding(root: &Path, needle: &[u8], found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => files_holding(&path, needle, found),
            Ok(kind)
                if kind.is_file()
                    && std::fs::read(&path)
                        .unwrap_or_default()
                        .windows(needle.len())
                        .any(|window| window == needle) =>
            {
                found.push(path);
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn a_placed_servers_secret_stays_off_disk_and_out_of_its_answer() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_placed_servers_secret_stays_off_disk_and_out_of_its_answer",
    ) {
        return;
    }
    const TOKEN: &str = "plc-9Vt4Kq71ZmXw83Lb";
    let (orch, home) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let config = server(
        marks.path(),
        serde_json::json!({"env": {"TOKEN": "${PROBE_TOKEN}"}, "secrets": ["PROBE_TOKEN"]}),
        HashMap::from([("PROBE_TOKEN".to_string(), TOKEN.to_string())]),
    )
    .await;
    let gateway = gateway(&orch);

    let answer = call(&gateway, "s", &config, "token").await.unwrap();
    assert!(
        answer.starts_with(&format!("length {} value ", TOKEN.len())),
        "the server received its secret: {answer}"
    );
    assert!(!answer.contains(TOKEN), "{answer}");

    let state = home.path().join("executor-home");
    let mut recorded = Vec::new();
    files_holding(&state, b"mcp-stdio/", &mut recorded);
    assert!(
        !recorded.is_empty(),
        "the executor's record of this process is on disk to be searched"
    );
    let mut leaked = Vec::new();
    files_holding(home.path(), TOKEN.as_bytes(), &mut leaked);
    assert!(leaked.is_empty(), "{leaked:?}");

    let pid = std::fs::read_to_string(marks.path().join("started")).unwrap();
    let listed = std::process::Command::new("ps")
        .args(["-o", "args=", "-p", pid.trim()])
        .output()
        .unwrap();
    assert!(listed.status.success(), "the server is still running");
    assert!(!String::from_utf8_lossy(&listed.stdout).contains(TOKEN));
    gateway.close_session("s").await;
}

#[tokio::test]
async fn a_large_answer_from_a_placed_server_arrives_whole() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_large_answer_from_a_placed_server_arrives_whole",
    ) {
        return;
    }
    let (orch, _config) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let config = server(marks.path(), serde_json::json!({}), HashMap::new()).await;
    let gateway = gateway(&orch);
    let answer = call(&gateway, "s", &config, "large").await.unwrap();
    assert_eq!(answer.len(), ANSWER_BYTES);
    assert!(answer.bytes().all(|byte| byte == b'x'));
    assert_eq!(starts(marks.path()), 1);
    gateway.close_session("s").await;
}

#[tokio::test]
async fn a_call_cut_off_by_unread_output_fails_naming_the_stop() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_call_cut_off_by_unread_output_fails_naming_the_stop",
    ) {
        return;
    }
    let (orch, _config) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let config = server(marks.path(), serde_json::json!({}), HashMap::new()).await;
    let gateway = RmcpGateway::new(Arc::new(ReadsLittle(NoOwnAccount(orch.clone()))));
    call(&gateway, "s", &config, "where").await.unwrap();
    let error = call(&gateway, "s", &config, "large").await.unwrap_err();
    assert!(
        error.contains("stopped by Cairn: too much of its output was waiting unread"),
        "{error}"
    );
    call(&gateway, "s", &config, "where").await.unwrap();
    assert_eq!(starts(marks.path()), 2, "the next call starts it again");
    gateway.close_session("s").await;
}

#[tokio::test]
async fn a_server_that_fails_to_connect_still_says_where_it_ran() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_server_that_fails_to_connect_still_says_where_it_ran",
    ) {
        return;
    }
    let (orch, _config) = supported_orchestrator().await;
    let config: McpServerConfig = serde_json::from_value(serde_json::json!({
        "command": "/bin/sh",
        "args": ["-c", "exit 7"],
    }))
    .unwrap();
    let gateway = gateway(&orch);
    let brokered = brokered(&config, &HashMap::new()).await;
    let error = call(&gateway, "s", &brokered, "where").await.unwrap_err();
    assert!(error.contains("exited with code 7"), "{error}");
    assert_eq!(
        gateway.last_run(SERVER, &config),
        Some(McpLastRun::On(LOCAL_EXECUTOR_NAME.into())),
        "it was sent its environment before it failed"
    );
}

#[tokio::test]
async fn a_reply_arrives_at_once_and_a_long_request_is_not_held_to_service_frames() {
    use cairn_common::security::{registry, SecretCategory, SecretId, SecretMaterial};
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_reply_arrives_at_once_and_a_long_request_is_not_held_to_service_frames",
    ) {
        return;
    }
    let _guard = registry()
        .register(
            SecretId::new("placed-stdio-test:leading-newline"),
            SecretCategory::BatchCapability,
            "placement test",
            SecretMaterial::from_bytes(b"\nPm4Yc8-placed-stdio-framing"),
        )
        .unwrap();
    let (orch, _config) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let config = server(marks.path(), serde_json::json!({}), HashMap::new()).await;
    let gateway = gateway(&orch);
    let first = call(&gateway, "s", &config, "where").await.unwrap();

    let padding = "y".repeat(200_000);
    let answer = gateway
        .call_tool(
            "s",
            SERVER,
            &config,
            "where",
            serde_json::json!({ "padding": padding }),
            Some(60_000),
        )
        .await
        .unwrap();
    assert_eq!(answer.text, first, "the same process answered");
    gateway.close_session("s").await;
}

async fn refused(orch: &Orchestrator, change: serde_json::Value) -> String {
    let marks = tempfile::tempdir().unwrap();
    let config = probe_config(marks.path(), change);
    refused_config(orch, marks.path(), &config).await
}

async fn refused_config(orch: &Orchestrator, marks: &Path, config: &McpServerConfig) -> String {
    let config = brokered(config, &HashMap::new()).await;
    let gateway = gateway(orch);
    let began = Instant::now();
    let error = call(&gateway, "s", &config, "where").await.unwrap_err();
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "refused after {:?}: {error}",
        began.elapsed()
    );
    assert_eq!(
        gateway.list_tools_fresh(SERVER, &config).await.err(),
        Some(error.clone()),
        "discovery and the Settings connection test are refused the same way"
    );
    assert_eq!(
        gateway.list_resources("s", SERVER, &config).await.err(),
        Some(error.clone())
    );
    assert_eq!(
        gateway
            .read_resource("s", SERVER, &config, "probe://any")
            .await
            .err(),
        Some(error.clone())
    );
    assert_eq!(starts(marks), 0, "nothing was started: {error}");
    error
}

#[tokio::test]
async fn with_no_machine_a_server_is_refused_and_nothing_starts() {
    let (orch, _config) = unattached_orchestrator().await;
    let error = refused(&orch, serde_json::json!({})).await;
    assert!(
        error.contains("no enrolled machine could run it"),
        "{error}"
    );
    assert!(error.contains("cairn executor add"), "{error}");
    let error = refused(
        &orch,
        serde_json::json!({"executor": {"name": "elsewhere"}}),
    )
    .await;
    assert!(error.contains("elsewhere"), "{error}");
}

#[tokio::test]
async fn a_machine_that_cannot_run_the_server_says_why() {
    let (orch, _config) = supported_orchestrator().await;
    let error = refused(&orch, serde_json::json!({"command": "/nowhere/linear-mcp"})).await;
    assert!(
        error.contains("program `/nowhere/linear-mcp` is not installed"),
        "{error}"
    );
    assert!(
        error.contains(&format!("`{LOCAL_EXECUTOR_NAME}` did not start it")),
        "{error}"
    );
    let error = refused(&orch, serde_json::json!({"cwd": "/nowhere/linear"})).await;
    assert!(
        error.contains("working directory `/nowhere/linear`"),
        "{error}"
    );

    advertise_support(&orch, false);
    for change in [
        serde_json::json!({}),
        serde_json::json!({"env": {"A": "b"}}),
    ] {
        let error = refused(&orch, change).await;
        assert!(error.contains("update that executor"), "{error}");
    }
}

#[tokio::test]
async fn a_machine_service_set_to_run_locally_is_refused_and_never_starts() {
    let (orch, _config) = unattached_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let mut config = probe_config(marks.path(), serde_json::json!({}));
    config.fleet_launch = Some(FleetLaunchMark {
        service_key: "desktop/driver".into(),
        machine: LOCAL_EXECUTOR_NAME.into(),
        overridden: true,
        credential_floor: false,
        set_by_json: None,
    });
    let error = refused_config(&orch, marks.path(), &config).await;
    assert!(
        error.contains("machine service `desktop/driver`"),
        "{error}"
    );
}

#[tokio::test]
async fn a_restarted_server_with_nowhere_left_to_run_is_refused() {
    if cairn_sandbox::skip_without_nested_sandbox(
        "a_restarted_server_with_nowhere_left_to_run_is_refused",
    ) {
        return;
    }
    let (orch, _config) = supported_orchestrator().await;
    let marks = tempfile::tempdir().unwrap();
    let config = server(
        marks.path(),
        serde_json::json!({"env": {"A": "b"}}),
        HashMap::new(),
    )
    .await;
    let gateway = gateway(&orch);
    call(&gateway, "s", &config, "where").await.unwrap();

    advertise_support(&orch, false);
    assert!(gateway.restart_connection("s", SERVER).await.unwrap());
    let error = call(&gateway, "s", &config, "where").await.unwrap_err();
    assert!(error.contains("update that executor"), "{error}");
    assert_eq!(starts(marks.path()), 1, "nothing started after the restart");
}
