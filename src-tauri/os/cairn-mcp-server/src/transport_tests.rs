//! One server, two transports.
//!
//! The same [`CairnMcpServer`] is served over a stdio-style byte stream and
//! over streamable HTTP, and every observable answer must match: the tool
//! inventory, each tool result (text, reminders, images), and the callback the
//! host receives. These tests are the behavioral half of the parity guarantee;
//! the structural half (no second tool router anywhere) lives in cairn-core's
//! source-structure suite.
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientConfig, ProgressNotificationParam,
    ProtocolVersion, RequestMetaObject,
};
use rmcp::service::{MaybeSendFuture, NotificationContext, RoleClient, RunningService};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ClientHandler, ClientLifecycleMode, ClientServiceExt, ServiceExt};

use crate::heartbeat::HEARTBEAT_INTERVAL;
use crate::output::CallbackOutcome;
use crate::server::{CairnMcpServer, Caller};
use crate::sink::RequestCaller;
use crate::test_support::RecordingSink;

const RUN: &str = "run-parity";

#[derive(Clone)]
struct VersionedClient(ProtocolVersion);

impl ClientHandler for VersionedClient {
    fn get_info(&self) -> ClientConfig {
        let mut info = ClientConfig::default();
        info.protocol_version = self.0.clone();
        info
    }
}

type Client = RunningService<RoleClient, VersionedClient>;

/// Serve a per-request server at `/mcp`, attaching `principal` to every request
/// the way the orchestrator's bearer middleware does.
async fn serve_http(sink: Arc<RecordingSink>, principal: Option<RequestCaller>) -> String {
    serve_http_beating(sink, principal, HEARTBEAT_INTERVAL).await
}

async fn serve_http_beating(
    sink: Arc<RecordingSink>,
    principal: Option<RequestCaller>,
    every: Duration,
) -> String {
    let service =
        StreamableHttpService::new(
            move || {
                Ok(CairnMcpServer::new(sink.clone(), Caller::PerRequest)
                    .with_heartbeat_interval(every))
            },
            LocalSessionManager::default().into(),
            StreamableHttpServerConfig::default(),
        );
    let mut router = Router::new().route_service("/mcp", service);
    if let Some(principal) = principal {
        router = router.layer(axum::Extension(principal));
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{address}/mcp")
}

async fn http_client(url: &str, version: ProtocolVersion) -> Client {
    VersionedClient(version)
        .serve(StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(url.to_string()),
        ))
        .await
        .expect("HTTP client initializes")
}

async fn stdio_client(sink: Arc<RecordingSink>) -> Client {
    let server = CairnMcpServer::new(
        sink,
        Caller::Fixed {
            run_id: Some(RUN.to_string()),
            cwd: String::new(),
        },
    );
    let (server_side, client_side) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        let _ = server
            .serve(crate::classic_stdio_transport(server_side))
            .await
            .unwrap()
            .waiting()
            .await;
    });
    VersionedClient(ProtocolVersion::V_2025_11_25)
        .serve(client_side)
        .await
        .expect("stdio client initializes")
}

fn args(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().unwrap().clone()
}

fn call(name: &'static str, arguments: serde_json::Value) -> CallToolRequestParams {
    CallToolRequestParams::new(name).with_arguments(args(arguments))
}

fn as_json(result: &CallToolResult) -> serde_json::Value {
    serde_json::to_value(result).unwrap()
}

/// What the host answers every call with: an envelope carrying text and an
/// image, plus two reminders, so every post-processing step is exercised.
fn host_answer() -> CallbackOutcome {
    CallbackOutcome {
        result: serde_json::to_string(&cairn_common::read::ReadBatchEnvelope {
            text: "=== cairn:~/ ===\nbody".to_string(),
            images: vec![cairn_common::read::ImageBlock::inline(
                "image/png",
                "aGVsbG8=",
            )],
            segments: vec![],
            affordances: vec![],
            bodies: None,
        })
        .unwrap(),
        reminders: vec![
            "[Direct message from planner] hello".to_string(),
            "The worktree has uncommitted changes.".to_string(),
        ],
        transport_ok: true,
        failure: None,
        refusal: None,
    }
}

#[tokio::test]
async fn http_and_stdio_serve_identical_tools_results_and_callbacks() {
    let stdio_sink = RecordingSink::answering(host_answer());
    let http_sink = RecordingSink::answering(host_answer());
    let stdio = stdio_client(stdio_sink.clone()).await;
    let url = serve_http(
        http_sink.clone(),
        Some(RequestCaller::Run {
            run_id: RUN.to_string(),
        }),
    )
    .await;
    let http = http_client(&url, ProtocolVersion::V_2025_11_25).await;

    let stdio_tools = serde_json::to_value(stdio.list_tools(None).await.unwrap().tools).unwrap();
    let http_tools = serde_json::to_value(http.list_tools(None).await.unwrap().tools).unwrap();
    assert_eq!(
        stdio_tools, http_tools,
        "tool names, descriptions, and schemas"
    );
    let names: Vec<&str> = http_tools
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names.len(), 3);
    for verb in ["read", "write", "run"] {
        assert!(names.contains(&verb), "{names:?}");
    }

    let calls = [
        call(
            "read",
            serde_json::json!({"paths": ["cairn:~/", "file:src/lib.rs"]}),
        ),
        call(
            "run",
            serde_json::json!({"commands": [{"command": "hostname"}]}),
        ),
        call(
            "write",
            serde_json::json!({"changes": [{
                "target": "cairn:~/todos",
                "mode": "append",
                "payload": {"todos": [{"content": "x", "status": "pending"}]}
            }]}),
        ),
    ];
    for (metadata, expected_id) in [
        (None, None),
        (
            Some(serde_json::json!({"claudecode/toolUseId": "claude-id"})),
            Some("claude-id"),
        ),
        (
            Some(serde_json::json!({"callId": "codex-id"})),
            Some("codex-id"),
        ),
        (
            Some(serde_json::json!({"claudecode/toolUseId": 7, "callId": false})),
            None,
        ),
        (
            Some(serde_json::json!({"claudecode/toolUseId": null, "callId": "fallback-id"})),
            Some("fallback-id"),
        ),
        // A blank id is absent: it would key every such call to one row.
        (
            Some(serde_json::json!({"claudecode/toolUseId": "", "callId": " \t"})),
            None,
        ),
        (
            Some(serde_json::json!({"claudecode/toolUseId": "  ", "callId": "fallback-id"})),
            Some("fallback-id"),
        ),
    ] {
        for mut params in calls.clone() {
            if let Some(metadata) = &metadata {
                let mut meta = RequestMetaObject::default();
                for (key, value) in metadata.as_object().unwrap() {
                    meta.insert(key.clone(), value.clone());
                }
                meta.insert("threadId".into(), serde_json::json!("forged-thread"));
                meta.insert("runId".into(), serde_json::json!("forged-run"));
                params.meta = Some(meta);
            }
            let name = params.name.clone();
            let over_stdio = stdio.call_tool(params.clone()).await.unwrap();
            let over_http = http.call_tool(params).await.unwrap();
            assert_eq!(as_json(&over_stdio), as_json(&over_http), "{name}");
            let text = as_json(&over_http).to_string();
            assert!(text.contains("<system-reminder>"), "{name}: {text}");
            for (sink, expected_thread) in [
                (&stdio_sink, metadata.as_ref().map(|_| "forged-thread")),
                (&http_sink, None),
            ] {
                let request = sink.requests().pop().unwrap();
                assert_eq!(request.tool_use_id.as_deref(), expected_id);
                assert_eq!(request.run_id.as_deref(), Some(RUN));
                assert_eq!(request.thread_id.as_deref(), expected_thread);
            }
        }
        let mut resource = rmcp::model::ReadResourceRequestParams::new("cairn://p/cairn/1");
        if let Some(metadata) = &metadata {
            resource.meta = Some(serde_json::from_value(metadata.clone()).unwrap());
        }
        stdio.read_resource(resource.clone()).await.unwrap();
        http.read_resource(resource).await.unwrap();
        for sink in [&stdio_sink, &http_sink] {
            let request = sink.requests().pop().unwrap();
            assert_eq!(request.tool_use_id.as_deref(), expected_id);
            assert_eq!(request.run_id.as_deref(), Some(RUN));
        }
    }
    // The image-bearing verbs lift the envelope's image into its own block.
    let read = http
        .call_tool(call("read", serde_json::json!({"paths": ["cairn:~/"]})))
        .await
        .unwrap();
    assert!(read.content.iter().any(|block| block.as_image().is_some()));
    assert_eq!(http_sink.requests().last().unwrap().tool_use_id, None);

    // And the host saw the same callbacks, attributed to the same run.
    let strip = |sink: &RecordingSink| {
        sink.requests()
            .into_iter()
            .take(3)
            .map(|request| (request.run_id, request.tool, request.payload))
            .collect::<Vec<_>>()
    };
    assert_eq!(strip(&stdio_sink), strip(&http_sink));
    assert!(http_sink
        .requests()
        .iter()
        .all(|request| request.run_id.as_deref() == Some(RUN)));

    stdio.cancel().await.unwrap();
    http.cancel().await.unwrap();
}

#[tokio::test]
async fn http_initializes_at_the_protocol_versions_the_clis_use() {
    let sink = RecordingSink::answering(host_answer());
    let url = serve_http(
        sink.clone(),
        Some(RequestCaller::Run {
            run_id: RUN.to_string(),
        }),
    )
    .await;

    // Codex speaks 2025-06-18; Claude falls back to 2025-11-25.
    for version in [ProtocolVersion::V_2025_06_18, ProtocolVersion::V_2025_11_25] {
        let client = http_client(&url, version.clone()).await;
        assert_eq!(client.peer_info().unwrap().protocol_version, version);
        assert_eq!(client.list_tools(None).await.unwrap().tools.len(), 3);
        client.cancel().await.unwrap();
    }

    // Claude tries `server/discover` at 2026-07-28 first. The server declines
    // it, which is what sends the client to classic initialization.
    let auto = VersionedClient(ProtocolVersion::V_2025_11_25)
        .serve_with_lifecycle(
            StreamableHttpClientTransport::from_config(
                StreamableHttpClientTransportConfig::with_uri(url.clone()),
            ),
            ClientLifecycleMode::Auto {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
                legacy_version: Some(ProtocolVersion::V_2025_11_25),
            },
        )
        .await
        .expect("an auto client falls back to classic initialization");
    assert_eq!(
        auto.peer_info().unwrap().protocol_version,
        ProtocolVersion::V_2025_11_25
    );
    assert_eq!(auto.list_tools(None).await.unwrap().tools.len(), 3);
    assert!(auto
        .list_resources(None)
        .await
        .unwrap()
        .resources
        .is_empty());
    let result = auto
        .call_tool(call("read", serde_json::json!({"paths": ["cairn:~/"]})))
        .await
        .unwrap();
    assert_ne!(result.is_error, Some(true));
    assert_eq!(sink.requests().len(), 1);
    assert_eq!(sink.requests()[0].run_id.as_deref(), Some(RUN));
    auto.cancel().await.unwrap();
}

#[tokio::test]
async fn a_request_without_an_authenticated_run_is_refused() {
    let sink = RecordingSink::answering(host_answer());
    let url = serve_http(sink.clone(), None).await;
    let client = http_client(&url, ProtocolVersion::V_2025_11_25).await;

    let error = client
        .call_tool(call("read", serde_json::json!({"paths": ["cairn:~/"]})))
        .await
        .expect_err("a call with no principal must fail closed");
    let text = error.to_string();
    assert!(text.contains("no authenticated Cairn caller"), "{text}");
    assert!(sink.requests().is_empty(), "nothing reached the host");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_client_chosen_thread_id_never_reaches_the_host_over_http() {
    let sink = RecordingSink::answering(host_answer());
    let url = serve_http(
        sink.clone(),
        Some(RequestCaller::Run {
            run_id: RUN.to_string(),
        }),
    )
    .await;
    let client = http_client(&url, ProtocolVersion::V_2025_11_25).await;

    let mut meta = RequestMetaObject::default();
    meta.insert(
        "threadId".to_string(),
        serde_json::Value::String("another-runs-thread".to_string()),
    );
    let mut params = call("read", serde_json::json!({"paths": ["cairn:~/"]}));
    params.meta = Some(meta);
    client.call_tool(params).await.unwrap();

    let request = sink.requests().pop().expect("the call reached the host");
    assert_eq!(request.run_id.as_deref(), Some(RUN));
    assert_eq!(request.thread_id, None);
    assert_eq!(request.cwd, "", "a remote caller reports no residence");
    client.cancel().await.unwrap();
}

/// Raw JSON-RPC: no client SDK may add metadata or reopen the connection.
#[tokio::test]
async fn discovery_fallback_lists_and_calls_on_the_same_stdio_connection() {
    stdio_wire_lifecycle(true, "2025-11-25").await;
}

#[tokio::test]
async fn direct_classic_stdio_lists_and_calls_without_inline_metadata() {
    for version in ["2024-11-05", "2025-06-18", "2025-11-25"] {
        stdio_wire_lifecycle(false, version).await;
    }
}

async fn stdio_wire_lifecycle(discover: bool, version: &str) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let sink = RecordingSink::answering(host_answer());
    let server = CairnMcpServer::new(
        sink.clone(),
        Caller::Fixed {
            run_id: Some(RUN.into()),
            cwd: String::new(),
        },
    );
    let (server_side, client_side) = tokio::io::duplex(1 << 20);
    let task = tokio::spawn(async move {
        server
            .serve(crate::classic_stdio_transport(server_side))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (reader, mut writer) = tokio::io::split(client_side);
    let mut lines = BufReader::new(reader).lines();
    let requests = [
        serde_json::json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{},
            "io.modelcontextprotocol/clientInfo":{"name":"wire-probe","version":"1"}
        }}}),
        serde_json::json!({"jsonrpc":"2.0","id":2,"method":"initialize","params":{
            "protocolVersion":version,"capabilities":{},"clientInfo":{"name":"wire-probe","version":"1"}
        }}),
        serde_json::json!({"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}),
        serde_json::json!({"jsonrpc":"2.0","id":4,"method":"resources/list","params":{}}),
        serde_json::json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{
            "name":"read","arguments":{"paths":["cairn:~/"]}
        }}),
    ];
    for request in requests.into_iter().skip(usize::from(!discover)) {
        writer
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let line = tokio::time::timeout(std::time::Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let response: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], request["id"]);
        match request["id"].as_u64().unwrap() {
            1 => assert_eq!(response["error"]["code"], -32601, "{response}"),
            2 => {
                assert_eq!(response["result"]["protocolVersion"], version, "{response}");
                writer
                    .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
                    .await
                    .unwrap();
            }
            3 => {
                let mut names: Vec<_> = response["result"]["tools"]
                    .as_array()
                    .unwrap_or_else(|| panic!("tools/list failed: {response}"))
                    .iter()
                    .map(|tool| tool["name"].as_str().unwrap())
                    .collect();
                names.sort();
                assert_eq!(names, ["read", "run", "write"]);
            }
            4 => assert_eq!(
                response["result"]["resources"],
                serde_json::json!([]),
                "{response}"
            ),
            5 => {
                assert!(response.get("error").is_none(), "{response}");
                assert_eq!(response["result"]["isError"], false, "{response}");
            }
            _ => unreachable!(),
        }
    }
    let requests = sink.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].tool, "read_batch");
    assert_eq!(requests[0].run_id.as_deref(), Some(RUN));
    drop(writer);
    drop(lines);
    task.await.unwrap();
}

type WireLines =
    tokio::io::Lines<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>;
type WireWriter = tokio::io::WriteHalf<tokio::io::DuplexStream>;

/// A raw stdio connection to a fixed server over `sink`, initialized.
async fn initialized_stdio_wire(sink: Arc<RecordingSink>) -> (WireLines, WireWriter) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let server = CairnMcpServer::new(
        sink,
        Caller::Fixed {
            run_id: Some(RUN.into()),
            cwd: String::new(),
        },
    );
    let (server_side, client_side) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        let _ = server
            .serve(crate::classic_stdio_transport(server_side))
            .await
            .unwrap()
            .waiting()
            .await;
    });
    let (reader, mut writer) = tokio::io::split(client_side);
    let mut lines = BufReader::new(reader).lines();
    let initialize = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"wire-probe","version":"1"}
    }});
    writer
        .write_all(format!("{initialize}\n").as_bytes())
        .await
        .unwrap();
    let response: serde_json::Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(response["id"], 1, "{response}");
    writer
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await
        .unwrap();
    (lines, writer)
}

/// Send one `read` call with `meta` as its `_meta`, held by the sink, and
/// collect every notification that precedes its response, each stamped with
/// the virtual time since the call was sent. The connection is handed back
/// still open, so the caller can keep listening.
async fn held_stdio_call(
    meta: Option<serde_json::Value>,
) -> (
    Vec<(Duration, serde_json::Value)>,
    Duration,
    (WireLines, WireWriter),
) {
    use tokio::io::AsyncWriteExt;
    let hold = HEARTBEAT_INTERVAL * 5 + HEARTBEAT_INTERVAL / 2;
    let sink = RecordingSink::answering_after(host_answer(), hold);
    let (mut lines, mut writer) = initialized_stdio_wire(sink).await;
    let mut params = serde_json::json!({"name":"read","arguments":{"paths":["cairn:~/"]}});
    if let Some(meta) = meta {
        params["_meta"] = meta;
    }
    let call = serde_json::json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":params});
    let sent = tokio::time::Instant::now();
    writer
        .write_all(format!("{call}\n").as_bytes())
        .await
        .unwrap();
    let mut notifications = Vec::new();
    let answered = loop {
        let line = tokio::time::timeout(hold + HEARTBEAT_INTERVAL, lines.next_line())
            .await
            .expect("the held call answers")
            .unwrap()
            .unwrap();
        let message: serde_json::Value = serde_json::from_str(&line).unwrap();
        if message["id"] == 5 {
            assert!(message.get("error").is_none(), "{message}");
            break sent.elapsed();
        }
        notifications.push((sent.elapsed(), message));
    };
    (notifications, answered, (lines, writer))
}

/// Virtual time: the duplex pipe has no I/O driver, so a paused clock advances
/// straight to the next beat and the timings below are exact.
#[tokio::test(start_paused = true)]
async fn a_held_stdio_call_reports_progress_on_its_token_until_it_answers() {
    let (notifications, answered, (mut lines, _writer)) =
        held_stdio_call(Some(serde_json::json!({"progressToken": 7}))).await;

    assert_eq!(answered, HEARTBEAT_INTERVAL * 5 + HEARTBEAT_INTERVAL / 2);
    assert_eq!(notifications.len(), 5, "{notifications:?}");
    for (beat, (at, message)) in (1u32..).zip(&notifications) {
        assert_eq!(message["method"], "notifications/progress", "{message}");
        assert_eq!(message["params"]["progressToken"], 7, "{message}");
        assert_eq!(
            message["params"]["progress"].as_f64(),
            Some(f64::from(beat)),
            "{message}"
        );
        assert!(message["params"].get("total").is_none(), "{message}");
        assert_eq!(*at, HEARTBEAT_INTERVAL * beat, "beat {beat}");
    }
    assert_eq!(
        notifications[0].1["params"]["message"],
        "read still running (60s elapsed)"
    );

    // Nothing follows the answer.
    let after = tokio::time::timeout(HEARTBEAT_INTERVAL * 3, lines.next_line()).await;
    assert!(after.is_err(), "a message followed the answer: {after:?}");
}

/// Once the client cancels a held call, nothing more is sent for it: no beat
/// on a token the client has forgotten, and (rmcp drops a cancelled request's
/// response) no answer when the held work finally finishes.
#[tokio::test(start_paused = true)]
async fn a_cancelled_stdio_call_stops_its_heartbeat() {
    use tokio::io::AsyncWriteExt;
    let hold = HEARTBEAT_INTERVAL * 10;
    let sink = RecordingSink::answering_after(host_answer(), hold);
    let (mut lines, mut writer) = initialized_stdio_wire(sink).await;
    let call = serde_json::json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{
        "name":"read","arguments":{"paths":["cairn:~/"]},"_meta":{"progressToken":7}
    }});
    writer
        .write_all(format!("{call}\n").as_bytes())
        .await
        .unwrap();
    for beat in 1u32..=2 {
        let line = tokio::time::timeout(HEARTBEAT_INTERVAL * 2, lines.next_line())
            .await
            .expect("a beat arrives")
            .unwrap()
            .unwrap();
        let message: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(message["method"], "notifications/progress", "{message}");
        assert_eq!(
            message["params"]["progress"].as_f64(),
            Some(f64::from(beat)),
            "{message}"
        );
    }

    let cancel = serde_json::json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":5}});
    writer
        .write_all(format!("{cancel}\n").as_bytes())
        .await
        .unwrap();
    // Listen past the moment the held work finishes.
    let after = tokio::time::timeout(hold, lines.next_line()).await;
    assert!(
        after.is_err(),
        "a message followed the cancellation: {after:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_held_stdio_call_without_a_progress_token_hears_no_heartbeat() {
    let (notifications, answered, _connection) = held_stdio_call(None).await;
    assert_eq!(answered, HEARTBEAT_INTERVAL * 5 + HEARTBEAT_INTERVAL / 2);
    assert!(notifications.is_empty(), "{notifications:?}");
}

/// A client that records every progress notification it hears.
#[derive(Clone)]
struct ProgressClient(tokio::sync::mpsc::UnboundedSender<ProgressNotificationParam>);

impl ClientHandler for ProgressClient {
    fn get_info(&self) -> ClientConfig {
        let mut info = ClientConfig::default();
        info.protocol_version = ProtocolVersion::V_2025_11_25;
        info
    }

    fn on_progress(
        &self,
        params: ProgressNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) -> impl std::future::Future<Output = ()> + MaybeSendFuture + '_ {
        let _ = self.0.send(params);
        std::future::ready(())
    }
}

/// Over streamable HTTP, rmcp routes a call's progress onto that request's own
/// response stream, so the client hears it before the result.
#[tokio::test]
async fn a_held_http_call_reports_progress_on_its_own_stream() {
    let every = Duration::from_millis(25);
    let sink = RecordingSink::answering_after(host_answer(), every * 10);
    let url = serve_http_beating(
        sink,
        Some(RequestCaller::Run {
            run_id: RUN.to_string(),
        }),
        every,
    )
    .await;
    let (tx, mut heard) = tokio::sync::mpsc::unbounded_channel();
    let client = ProgressClient(tx)
        .serve(StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(url),
        ))
        .await
        .expect("HTTP client initializes");

    // rmcp's client stamps every request with a progress token of its own, as
    // the Claude CLI does.
    let result = client
        .call_tool(call("read", serde_json::json!({"paths": ["cairn:~/"]})))
        .await
        .unwrap();
    assert_ne!(result.is_error, Some(true));

    // A notification that preceded the result may reach the handler just
    // after it; let those settle before counting.
    tokio::time::sleep(every * 2).await;
    let mut beats = Vec::new();
    while let Ok(progress) = heard.try_recv() {
        beats.push(progress);
    }
    assert!(beats.len() >= 3, "{beats:?}");
    assert!(
        beats
            .iter()
            .all(|beat| beat.progress_token == beats[0].progress_token),
        "{beats:?}"
    );
    assert!(
        beats
            .windows(2)
            .all(|pair| pair[0].progress < pair[1].progress),
        "{beats:?}"
    );

    tokio::time::sleep(every * 5).await;
    assert!(
        heard.try_recv().is_err(),
        "progress continued after the result"
    );
    client.cancel().await.unwrap();
}

/// The `run` log line once cut the redacted first command at byte 100, which
/// panics inside a multi-byte character; the call was never answered and never
/// reached the runner. Each case must be forwarded whole and answered.
#[tokio::test]
async fn a_run_with_a_multibyte_character_at_byte_100_is_forwarded_and_answered() {
    // '✗' at bytes 98..101: the old cut fell inside it.
    let across = format!("echo {}✗ done", "a".repeat(93));
    assert_eq!(across.find('✗'), Some(98));
    // A 4-byte emoji at bytes 96..100, ending exactly at the cut.
    let ending = format!("echo {}🙂 done", "b".repeat(91));
    assert_eq!(ending.find('🙂'), Some(96));
    for command in [across, ending] {
        let sink = RecordingSink::answering(host_answer());
        let client = stdio_client(sink.clone()).await;
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            client.call_tool(call(
                "run",
                serde_json::json!({"commands": [{"command": command.clone()}]}),
            )),
        )
        .await
        .expect("the call is answered")
        .expect("the call succeeds at the protocol level");
        assert!(!result.content.is_empty(), "{result:?}");
        let forwarded = sink.requests();
        assert_eq!(forwarded.len(), 1, "{command}");
        assert_eq!(forwarded[0].payload["commands"][0]["command"], command);
        client.cancel().await.unwrap();
    }
}

/// A sink that panics on any call whose payload carries `PANIC_HOOK`, and
/// otherwise answers as the host does. It keeps the outcome handles of the
/// calls it panicked on.
#[derive(Default)]
struct PanicOnMarkerSink {
    panicked_callback_ids: std::sync::Mutex<Vec<Option<String>>>,
}

impl crate::sink::CallbackSink for PanicOnMarkerSink {
    fn call<'a>(
        &'a self,
        request: &'a cairn_common::protocol::CallbackRequest,
    ) -> crate::sink::BoxFuture<'a, CallbackOutcome> {
        Box::pin(async move {
            if request.payload.to_string().contains("PANIC_HOOK") {
                self.panicked_callback_ids
                    .lock()
                    .unwrap()
                    .push(request.callback_id.clone());
                panic!("test hook: the sink panicked");
            }
            host_answer()
        })
    }

    fn describe(&self) -> &str {
        "panicking sink"
    }
}

async fn send_line(
    write: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>,
    message: serde_json::Value,
) {
    use tokio::io::AsyncWriteExt;
    let mut line = message.to_string();
    line.push('\n');
    write.write_all(line.as_bytes()).await.unwrap();
}

/// A handler that panics answers its own request id exactly once, as a tool
/// error, and the same connection answers the next request normally. Spoken
/// as raw JSON-RPC lines so a duplicate or missing reply cannot be hidden by a
/// client's correlation.
#[tokio::test]
async fn a_panicking_handler_answers_its_request_once_and_the_connection_serves_the_next() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let sink = Arc::new(PanicOnMarkerSink::default());
    let server = CairnMcpServer::new(
        Arc::clone(&sink) as Arc<dyn crate::sink::CallbackSink>,
        Caller::Fixed {
            run_id: Some(RUN.to_string()),
            cwd: String::new(),
        },
    );
    let (server_side, client_side) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        let _ = server
            .serve(crate::classic_stdio_transport(server_side))
            .await
            .unwrap()
            .waiting()
            .await;
    });
    let (read, mut write) = tokio::io::split(client_side);
    let mut lines = BufReader::new(read).lines();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    async fn next_message<R: tokio::io::AsyncBufRead + Unpin>(
        lines: &mut tokio::io::Lines<R>,
        deadline: tokio::time::Instant,
    ) -> serde_json::Value {
        let line = tokio::time::timeout_at(deadline, lines.next_line())
            .await
            .expect("the server answers in time")
            .unwrap()
            .expect("the connection stays open");
        serde_json::from_str(&line).unwrap()
    }

    send_line(
        &mut write,
        serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "raw", "version": "0"}
        }}),
    )
    .await;
    let initialized = next_message(&mut lines, deadline).await;
    assert_eq!(initialized["id"], 1, "{initialized}");
    send_line(
        &mut write,
        serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    )
    .await;
    send_line(
        &mut write,
        serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
            "name": "run", "arguments": {"commands": [{"command": "echo PANIC_HOOK"}]}
        }}),
    )
    .await;
    send_line(
        &mut write,
        serde_json::json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
            "name": "read", "arguments": {"paths": ["cairn:~/"]}
        }}),
    )
    .await;
    send_line(
        &mut write,
        serde_json::json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {
            "name": "write", "arguments": {"changes": [{
                "target": "cairn:~/todos", "mode": "append",
                "payload": {"content": "PANIC_HOOK"}
            }]}
        }}),
    )
    .await;

    let mut replies = Vec::new();
    while ![2, 3, 4]
        .iter()
        .all(|id| replies.iter().any(|r: &serde_json::Value| r["id"] == *id))
    {
        let message = next_message(&mut lines, deadline).await;
        if message.get("id").is_some() {
            replies.push(message);
        }
    }
    // A duplicate would follow closely; give one the chance to arrive.
    while let Ok(Ok(Some(line))) =
        tokio::time::timeout(Duration::from_millis(300), lines.next_line()).await
    {
        let message: serde_json::Value = serde_json::from_str(&line).unwrap();
        if message.get("id").is_some() {
            replies.push(message);
        }
    }
    let for_id = |id: i64| -> Vec<&serde_json::Value> {
        replies.iter().filter(|reply| reply["id"] == id).collect()
    };
    assert_eq!(for_id(2).len(), 1, "{replies:?}");
    assert_eq!(for_id(3).len(), 1, "{replies:?}");
    assert_eq!(for_id(4).len(), 1, "{replies:?}");

    let panicked = &for_id(2)[0]["result"];
    assert_eq!(panicked["isError"], true, "{panicked}");
    let text = panicked["content"][0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("Cairn's tool shim hit an internal error handling this `run` call after sending it to the runner"),
        "{text}"
    );
    assert!(
        text.contains("internal error: test hook: the sink panicked"),
        "{text}"
    );

    let answered = &for_id(3)[0]["result"];
    assert_ne!(answered["isError"], true, "{answered}");
    assert!(
        answered["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("body"),
        "{answered}"
    );

    // A write that panicked after it was sent names the outcome handle the
    // request carried, as an answer the transport lost does.
    let sent_ids = sink.panicked_callback_ids.lock().unwrap().clone();
    let write_id = sent_ids
        .iter()
        .flatten()
        .next()
        .expect("the write was sent with an outcome handle");
    let panicked_write = &for_id(4)[0]["result"];
    assert_eq!(panicked_write["isError"], true, "{panicked_write}");
    let text = panicked_write["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("Effect unknown") && text.contains(&format!("cairn:~/writes/{write_id}")),
        "{text}"
    );
}
