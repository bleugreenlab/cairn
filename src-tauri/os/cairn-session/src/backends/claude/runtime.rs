use crate::agent_process::completion::{ClaudeTurnContext, ClaudeTurnOutcome};
use crate::agent_process::process::{AgentProcessState, RunOccupancy};
use crate::config::BackendFailure;
use cairn_common::security::StderrTail;
use cairn_domain::ContextTokenState;
use cairn_models::types::usage::ProviderUsageSnapshot;
use cairn_models::wire::claude_stream::{ProviderDepletion, RateLimitInfo, StreamEvidence};
use cairn_models::wire::ProviderRefusal;
use cairn_platform::services::emitter::EventEmitter;
use std::sync::Arc;

pub trait ClaudeHost: Send + Sync {
    fn transcripts(&self) -> &dyn crate::transcripts::TranscriptHost;
    fn error(&self, message: &str);
    fn stop_process(&self);
    fn startup_rejected(&self, message: &str);
    fn first_output(&self);
    fn initialized(&self);
    fn capture_output(&self, output: serde_json::Value);
    fn rate_limit(&self, snapshot: ProviderUsageSnapshot, info: Option<&RateLimitInfo>) -> bool;
    fn provider_limit_result(&self, report: ProviderLimitReport<'_>) -> bool;
    fn provider_refusal(&self, _refusal: &ProviderRefusal) -> bool {
        false
    }
    fn context_snapshot(&self, snapshot: ContextTokenState);
    fn native_compaction(&self, compaction: NativeCompaction);
    fn complete(&self, outcome: ClaudeTurnOutcome, context: ClaudeTurnContext);
    fn artifact_handoff(&self);
    fn interrupt(&self) -> Result<(), String>;
    fn recover_watchdog(
        &self,
        identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String>;
    fn credential_rejected(&self);
    fn credential_acknowledged(&self, generation: u64);

    fn eof(&self, report: ClaudeEof);
}

#[derive(Debug, Clone, Copy)]
pub struct ProviderLimitReport<'a> {
    pub result_text: Option<&'a str>,
    pub depletion: ProviderDepletion,
    pub block_recorded: bool,
    pub blocking_reset: Option<i64>,
    pub tool_in_flight: bool,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeCompaction {
    pub trigger: Option<String>,
    pub pre_tokens: Option<i64>,
}

impl NativeCompaction {
    pub(super) fn of(data: &serde_json::Value) -> Self {
        let metadata = data.get("compact_metadata");
        let field = |name: &str| metadata.and_then(|metadata| metadata.get(name));
        Self {
            trigger: field("trigger")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string),
            pre_tokens: field("pre_tokens").and_then(serde_json::Value::as_i64),
        }
    }
}

pub struct ClaudeEof {
    pub evidence: StreamEvidence,
    pub persisted_rate_limit_quarantine: bool,
    pub pending_depletion: Option<ProviderDepletion>,
    pub depletion_handled: bool,
    pub turn_block_recorded: bool,
    pub blocking_reset: Option<i64>,
    pub tool_in_flight: bool,
    pub terminal_tool_called: bool,
    pub backend_failure: Option<BackendFailure>,
    pub stderr: Option<StderrTail>,
}

#[derive(Clone)]
pub struct ClaudeRuntime {
    pub process_state: Arc<AgentProcessState>,
    pub emitter: Arc<dyn EventEmitter>,
    pub boot_id: String,
    pub host: Arc<dyn ClaudeHost>,
}
impl ClaudeRuntime {
    pub(super) fn was_interrupted(&self, run_id: &str) -> bool {
        self.process_state
            .get_occupancy(run_id)
            .is_some_and(|o| matches!(o, RunOccupancy::Idle))
    }
}

pub const CLAUDE_BACKEND_NAME: &str = "Claude";
