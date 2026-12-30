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
        reminder_images: Vec::new(),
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
async fn a_read_reaches_the_host_with_the_keys_its_model_sent() {
    let sink = RecordingSink::answering(host_answer());
    let client = stdio_client(sink.clone()).await;
    for sent in [
        serde_json::json!({"path": "file:README.md"}),
        serde_json::json!({"from": "cairn:~/calls/5", "branch": "main"}),
    ] {
        client.call_tool(call("read", sent.clone())).await.unwrap();
        let forwarded = sink.requests().pop().unwrap().payload;
        for (key, value) in sent.as_object().unwrap() {
            assert_eq!(&forwarded[key], value, "{forwarded}");
        }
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
    assert_eq!(names.len(), 4);
    for verb in ["read", "search", "write", "run"] {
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
    let read = http
        .call_tool(call("read", serde_json::json!({"paths": ["cairn:~/"]})))
        .await
        .unwrap();
    assert!(read.content.iter().any(|block| block.as_image().is_some()));
    assert_eq!(http_sink.requests().last().unwrap().tool_use_id, None);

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

    for version in [ProtocolVersion::V_2025_06_18, ProtocolVersion::V_2025_11_25] {
        let client = http_client(&url, version.clone()).await;
        assert_eq!(client.peer_info().unwrap().protocol_version, version);
        assert_eq!(client.list_tools(None).await.unwrap().tools.len(), 4);
        client.cancel().await.unwrap();
    }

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
    assert_eq!(auto.list_tools(None).await.unwrap().tools.len(), 4);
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
                assert_eq!(names, ["read", "run", "search", "write"]);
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

// WHY: the duplex pipe has no I/O driver, so a paused clock jumps straight to the next beat.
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

    let after = tokio::time::timeout(HEARTBEAT_INTERVAL * 3, lines.next_line()).await;
    assert!(after.is_err(), "a message followed the answer: {after:?}");
}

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

    // WHY: rmcp's client stamps every request with a progress token, as the Claude CLI does.
    let result = client
        .call_tool(call("read", serde_json::json!({"paths": ["cairn:~/"]})))
        .await
        .unwrap();
    assert_ne!(result.is_error, Some(true));

    // WHY: a notification sent before the result can reach the handler just after it.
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

#[tokio::test]
async fn a_run_with_a_multibyte_character_at_byte_100_is_forwarded_and_answered() {
    // WHY: '✗' spans bytes 98..101 and the emoji ends at byte 100, either side of the 100-byte
    // cut the log line once made.
    let across = format!("echo {}✗ done", "a".repeat(93));
    assert_eq!(across.find('✗'), Some(98));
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
    // WHY: a duplicate reply would follow closely, so wait briefly for one.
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
        text.contains("Effect unknown") && text.contains(&format!("cairn:~/calls?sent={write_id}")),
        "{text}"
    );
}
