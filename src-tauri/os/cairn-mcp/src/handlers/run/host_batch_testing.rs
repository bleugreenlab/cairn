use super::budget::CallDeadlines;
use super::host_batch::{run_suspendable_host_batch, HostBatch};
use super::placement::routed_cancel_detail;
use super::serve::answer_call;
use cairn_common::executor_protocol::CellOutcome;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::output::run_envelope;
use cairn_core::internal::runs::batches::records::RunBatchSettlement;
use cairn_core::internal::runs::batches::settlement::{
    failure_without_result, BatchAnswer, RUN_BATCH_SUSPENDED_MARKER,
};
use cairn_core::internal::runs::batches::testing::carried_by_codex;
use cairn_core::internal::runs::batches::types::RunSpec;
use cairn_core::internal::runs::batches::{detached, BatchControl};
use cairn_core_base::storage::RowExt as _;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub async fn run_parkable_item(
    orch: &Orchestrator,
    header: &str,
    spec: RunSpec,
    grace: Duration,
) -> String {
    let (settlement, batch) = batch_of(orch, (header.to_string(), spec), true).await;
    run_suspendable_host_batch(orch, settlement, batch, grace).await
}

pub fn machine_service_spec(
    server: &str,
    tool: &str,
    timeout: Option<u32>,
    key: cairn_config::fleet::MachineServiceKey,
    machine: &str,
) -> RunSpec {
    RunSpec::McpCall(Box::new(super::types::McpCallSpec {
        server: server.into(),
        tool: tool.into(),
        args: json!({}),
        timeout,
        background: None,
        route: super::types::McpRoute::MachineService {
            key,
            machine: Some(machine.into()),
        },
    }))
}

pub async fn wait_row(orch: &Orchestrator) -> (String, String) {
    orch.db
        .local
        .query_one(
            "SELECT state, condition_json FROM agent_waits WHERE run_id='run-1'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

pub async fn batch_of(
    orch: &Orchestrator,
    (header, spec): (String, RunSpec),
    parkable: bool,
) -> (RunBatchSettlement, HostBatch) {
    let mut payload = json!({"commands": [{"target": "cairn://responses/slow"}]});
    if parkable {
        cairn_common::protocol::stamp_callback_origin(
            &mut payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
    } else {
        carried_by_codex(orch).await;
    }
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: Some("run-1".into()),
        tool: "run".into(),
        tool_use_id: parkable.then(|| "tool-1".to_string()),
        payload,
        origin: None,
        callback_id: None,
    };
    let context = cairn_core_base::run_context::lookup_run_by_id(&orch.db.local, "run-1")
        .await
        .unwrap();
    let settlement = RunBatchSettlement {
        compile_coordinates: None,
        compile_attempt: None,
        cited: None,
        request: request.clone(),
        run_context: Some(context.clone()),
        commit_msg: None,
        verdict_only: true,
        revision_label: None,
        logical_resolution: None,
        snapshot_attribution: Default::default(),
        store_lock: None,
        routed_request: None,
        cwd: request.cwd.clone(),
        tool_use_id: "tool-1".into(),
        cd_advisory: String::new(),
        interpreter_tip: None,
        vcs: None,
        status_before: None,
        marker_escape: None,
        node_scratch: None,
        scratch_affinity: None,
        node_default: None,
        default_clear_notice: None,
        machine_notes: Vec::new(),
        prior_publication: None,
        item_count: 0,
    };
    let batch = HostBatch {
        sent_payload: request.payload.clone(),
        request: request.clone(),
        cwd: request.cwd.clone(),
        tool_use_id: "tool-1".into(),
        run_context: Some(context),
        resolved: vec![(header, Ok(spec))],
        sequential: false,
        stop_on_error: true,
    };
    (settlement, batch)
}

#[derive(Clone)]
pub enum FirstAnswer {
    Complete,
    Text(String),
    Result(cairn_core::internal::gateway::McpToolCallResult),
    InputRequired {
        input_requests: serde_json::Value,
        request_state: Option<String>,
    },
}

pub const TOOL_FINISHED: &str = "the tool finished with its input";

pub const TASK_FINISHED: &str = "the task finished its work";

pub fn slow_tool_progress() -> String {
    format!("thinking\u{7}\n hard\u{202E} {}", "x".repeat(300))
}

pub struct SlowTool {
    pub delay: Duration,
    pub scripts: std::collections::HashMap<String, (Duration, FirstAnswer)>,
    pub sent: Mutex<Option<Option<u32>>>,
    pub asked_progress: std::sync::atomic::AtomicBool,
    pub abandoned: Arc<std::sync::atomic::AtomicBool>,
    pub rounds: Mutex<Vec<(serde_json::Value, Option<String>)>>,
    pub polls: Mutex<Vec<String>>,
}

pub struct MarkAbandoned(Arc<std::sync::atomic::AtomicBool>, bool);

impl Drop for MarkAbandoned {
    fn drop(&mut self) {
        if !self.1 {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl cairn_core::internal::gateway::McpGateway for SlowTool {
    async fn list_tools(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
    ) -> Result<cairn_config::mcp_tools::McpToolCatalog, String> {
        Ok(Default::default())
    }
    async fn list_resources(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
    ) -> Result<Vec<cairn_core::internal::gateway::McpResourceDef>, String> {
        Ok(Vec::new())
    }
    async fn read_resource(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
        _: &str,
    ) -> Result<String, String> {
        Ok(String::new())
    }
    async fn call_tool_once(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
        tool: &str,
        _: serde_json::Value,
        input_responses: Option<serde_json::Value>,
        request_state: Option<String>,
        timeout_ms: Option<u32>,
        _: Option<&str>,
        progress: Option<cairn_core::internal::gateway::McpProgressSink>,
    ) -> Result<cairn_core::internal::gateway::McpCallOutcome, String> {
        use cairn_core::internal::gateway::{McpCallOutcome, McpProgress, McpToolCallResult};
        if let Some(input) = input_responses {
            self.rounds.lock().unwrap().push((input, request_state));
            return Ok(McpCallOutcome::Complete(McpToolCallResult::from_text(
                TOOL_FINISHED,
            )));
        }
        *self.sent.lock().unwrap() = Some(timeout_ms);
        if let Some(progress) = progress {
            self.asked_progress
                .store(true, std::sync::atomic::Ordering::SeqCst);
            progress(McpProgress::from_server(1.0, Some(5.0), Some("starting")));
            progress(McpProgress::from_server(
                2.0,
                Some(5.0),
                Some(&slow_tool_progress()),
            ));
        }
        let (delay, first) = self
            .scripts
            .get(tool)
            .cloned()
            .unwrap_or((self.delay, FirstAnswer::Complete));
        let mut pending = MarkAbandoned(self.abandoned.clone(), false);
        tokio::time::sleep(delay).await;
        pending.1 = true;
        Ok(match first {
            FirstAnswer::Complete => {
                McpCallOutcome::Complete(McpToolCallResult::from_text("the tool answered"))
            }
            FirstAnswer::Text(text) => {
                McpCallOutcome::Complete(McpToolCallResult::from_text(&text))
            }
            FirstAnswer::Result(result) => McpCallOutcome::Complete(result),
            FirstAnswer::InputRequired {
                input_requests,
                request_state,
            } => McpCallOutcome::InputRequired {
                input_requests,
                request_state,
            },
        })
    }
    async fn get_task(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
        task_id: &str,
    ) -> Result<cairn_core::internal::gateway::McpTaskOutcome, String> {
        self.polls.lock().unwrap().push(task_id.to_string());
        Ok(cairn_core::internal::gateway::McpTaskOutcome::Complete(
            cairn_core::internal::gateway::McpToolCallResult::from_text(TASK_FINISHED),
        ))
    }
    async fn close_session(&self, _: &str) {}
}

pub fn scripted_tool<'a>(
    orch: &Orchestrator,
    delay: Duration,
    scripts: impl IntoIterator<Item = (&'a str, Duration, FirstAnswer)>,
) -> Arc<SlowTool> {
    let tool = Arc::new(SlowTool {
        delay,
        scripts: scripts
            .into_iter()
            .map(|(name, delay, first)| (name.to_string(), (delay, first)))
            .collect(),
        sent: Mutex::new(None),
        asked_progress: std::sync::atomic::AtomicBool::new(false),
        abandoned: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        rounds: Mutex::new(Vec::new()),
        polls: Mutex::new(Vec::new()),
    });
    assert!(orch.set_mcp_gateway(tool.clone()).is_ok());
    tool
}

pub fn mcp_item_named(tool: &str, timeout: Option<u32>) -> (String, RunSpec) {
    (
        format!("cairn://mcp/fake/{tool}"),
        RunSpec::McpCall(Box::new(super::types::McpCallSpec {
            server: "fake".into(),
            tool: tool.into(),
            args: json!({}),
            timeout,
            background: None,
            route: super::types::McpRoute::Gateway {
                credential_key: "fake".into(),
                config: Box::new(serde_json::from_value(json!({})).unwrap()),
            },
        })),
    )
}

pub const REMINDER: &str = "\n\n<system-reminder>\nnote\n</system-reminder>";

pub async fn delivered(
    result: cairn_core::internal::gateway::McpToolCallResult,
    beside_text: bool,
) -> (
    cairn_common::read::RunBatchEnvelope,
    cairn_common::read::AnchoredText,
) {
    let orch = cairn_core::internal::runs::batches::testing::env().await;
    scripted_tool(
        &orch,
        Duration::ZERO,
        [
            ("look", Duration::ZERO, FirstAnswer::Result(result)),
            ("after", Duration::ZERO, FirstAnswer::Text("after".into())),
        ],
    );
    let (mut settlement, mut batch) = batch_of(&orch, mcp_item_named("look", None), false).await;
    if beside_text {
        let (header, spec) = mcp_item_named("after", None);
        batch.resolved.push((header, Ok(spec)));
    }
    for payload in [&mut settlement.request.payload, &mut batch.request.payload] {
        cairn_common::protocol::stamp_callback_origin(
            payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
    }
    let envelope =
        run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await;
    let envelope: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
    let mut edge =
        cairn_common::read::AnchoredText::new(envelope.text.clone(), envelope.images.clone());
    edge.push_str(REMINDER);
    (envelope, edge)
}

pub async fn eventually<T, F, Fut>(limit: Duration, mut found: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + limit;
    loop {
        if let Some(value) = found().await {
            return Some(value);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn tool_result_containing(orch: &Orchestrator, needle: &str) -> Option<String> {
    let needle = format!("%{needle}%");
    orch.db
        .local
        .query_text(
            "SELECT data FROM events WHERE event_type='tool_result' AND data LIKE ?1 LIMIT 1",
            (needle,),
        )
        .await
        .ok()
        .flatten()
}

pub fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

pub fn call_request(mut payload: serde_json::Value) -> McpCallbackRequest {
    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: Some("run-1".into()),
        tool: "run".into(),
        tool_use_id: Some("tool-1".into()),
        payload,
        origin: None,
    }
}

pub fn declared_payload() -> serde_json::Value {
    json!({"commands": [{"command": "cargo test", "timeout": 600_000}]})
}

pub fn batch_answer(text: &str) -> BatchAnswer {
    BatchAnswer::from_envelope(run_envelope(text.to_string(), Vec::new()))
}

pub async fn count(orch: &Orchestrator, sql: &str) -> i64 {
    orch.db
        .local
        .query_one(sql, (), |row| row.i64(0))
        .await
        .unwrap()
}

pub async fn successor_turns(orch: &Orchestrator) -> i64 {
    count(orch, "SELECT COUNT(*) FROM turns WHERE id <> 'pred-turn'").await
}

pub fn envelope_text(envelope: &str) -> String {
    serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(envelope)
        .map(|parsed| parsed.text)
        .unwrap_or_else(|_| envelope.to_string())
}

pub async fn detached_state(orch: &Orchestrator, request_id: &str) -> Option<String> {
    orch.db
        .local
        .query_text(
            "SELECT state FROM run_batch_detached WHERE request_id=?1",
            (request_id.to_string(),),
        )
        .await
        .ok()
        .flatten()
}

pub async fn run_batch_notices(orch: &Orchestrator) -> i64 {
    count(
        orch,
        "SELECT COUNT(*) FROM suppressed_wakes WHERE job_id='job-1' AND source_kind='run_batch'",
    )
    .await
}

pub async fn deliver_and_expect_one_notice(
    orch: &Orchestrator,
    request_id: &str,
    tx: tokio::sync::oneshot::Sender<BatchAnswer>,
    output: &str,
) {
    let open = detached_state(orch, request_id).await;
    assert!(
        matches!(open.as_deref(), Some("parked" | "running")),
        "{open:?}"
    );
    let _ = tx.send(batch_answer(output));
    eventually(Duration::from_secs(10), || async {
        (detached_state(orch, request_id).await.as_deref() == Some("settled")).then_some(())
    })
    .await
    .expect("the detached batch settles with its result");
    let stored = orch
        .db
        .local
        .query_text(
            "SELECT output FROM run_batch_detached WHERE request_id=?1",
            (request_id.to_string(),),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(stored.contains(output), "{stored}");
    eventually(Duration::from_secs(5), || async {
        (run_batch_notices(orch).await == 1).then_some(())
    })
    .await
    .expect("one notice reaches the job");
    tokio::time::sleep(ms(300)).await;
    assert_eq!(run_batch_notices(orch).await, 1, "delivered exactly once");
}

pub async fn detached_row(orch: &Orchestrator, request_id: &str) -> (String, i64, Option<String>) {
    orch.db
        .local
        .query_one(
            "SELECT state, holds_branch, waiting_on FROM run_batch_detached WHERE request_id=?1",
            (request_id.to_string(),),
            |r| Ok((r.text(0)?, r.i64(1)?, r.opt_text(2)?)),
        )
        .await
        .unwrap()
}

pub fn simulated_routed_batch(
    control: std::sync::Arc<BatchControl>,
    tx: tokio::sync::oneshot::Sender<BatchAnswer>,
    mut finish: tokio::sync::oneshot::Receiver<String>,
) -> tokio::task::JoinHandle<()> {
    let live = detached::LiveBatch::claim(&control);
    cairn_common::task::spawn(async move {
        let _live = live;
        let text = loop {
            if control.stop_placement.is_stopped() {
                break failure_without_result(
                    "r",
                    &CellOutcome::Cancelled {
                        request_id: control.request_id.clone(),
                        attempt_id: String::new(),
                    },
                    None,
                    control.commits,
                    routed_cancel_detail(&control, false),
                )
                .expect("a cancelled outcome is a failure")
                .text();
            }
            match finish.try_recv() {
                Ok(text) => break text,
                Err(_) => tokio::time::sleep(ms(20)).await,
            }
        };
        assert!(control.begin_settling(), "nothing abandoned the batch");
        control.set_verdict(detached::verdict_from_text(&text));
        let _ = tx.send(batch_answer(&text));
    })
}

pub async fn park_simulated_batch(
    orch: &Orchestrator,
    tool: &str,
    control: &std::sync::Arc<BatchControl>,
) -> tokio::sync::oneshot::Sender<String> {
    let request = McpCallbackRequest {
        tool_use_id: Some(tool.into()),
        ..call_request(
            json!({"commands": [{"command": "cargo nextest run"}], "commit_msg": "verify"}),
        )
    };
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(300),
        ms(4_000),
        None,
    );
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    simulated_routed_batch(control.clone(), tx, finish_rx);
    let text = answer_call(orch, &request, deadlines, control.clone(), rx).await;
    assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
    finish_tx
}

pub const BUILDER: &str = "cairn://p/prj/1/1/builder";
