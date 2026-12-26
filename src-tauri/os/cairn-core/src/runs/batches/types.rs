use crate::config::mcp_servers::McpServerConfig;
use cairn_common::{
    executor_protocol::ExecutorSelector,
    read::{AnchoredText, ImageBlock},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunPayload {
    #[serde(default)]
    pub commands: Vec<RunItem>,
    #[serde(default)]
    pub sequential: Option<bool>,
    #[serde(default)]
    pub stop_on_error: Option<bool>,
    #[serde(default)]
    pub commit_msg: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<ExecutorSelector>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<Vec<RunBucketProjection>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmission>,
    #[serde(default)]
    pub conflict_markers_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RunBucketProjection {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#as: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RunPatch {
    #[serde(alias = "oldString")]
    pub old_string: String,
    #[serde(alias = "newString")]
    pub new_string: String,
    #[serde(default, alias = "replaceAll", skip_serializing_if = "Option::is_none")]
    pub replace_all: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoped_tool: Option<ScopedToolSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_metrics: Option<Vec<String>>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub timeout: Option<u32>,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(default)]
    pub payload: Option<RunItemPayload>,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub background: Option<bool>,
    #[serde(default)]
    pub interpreter: Option<String>,
    #[serde(default)]
    pub repl: Option<String>,
    #[serde(default, rename = "waitFor")]
    pub wait_for: Option<WaitFor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmission>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RunAdmission {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) class: Option<cairn_common::executor_protocol::CellCommandClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) memory: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) exclusive: bool,
}

impl RunAdmission {
    pub fn stated(self) -> cairn_common::executor_protocol::StatedAdmission {
        cairn_common::executor_protocol::StatedAdmission {
            class: self.class,
            memory_bytes: self.memory,
            exclusive: self.exclusive,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum WaitFor {
    Duration {
        duration: WaitDuration,
    },
    Terminal {
        kind: TerminalWaitKind,
        #[serde(rename = "ref")]
        reference: String,
        on: TerminalWaitEvent,
        // WHY: serializes back to the shape the model sends, in lockstep with
        // cairn-cmd's `WaitForInput`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phrase: Option<String>,
    },
    Checks {
        kind: ChecksWaitKind,
        #[serde(rename = "ref")]
        reference: String,
        on: ChecksWaitEvent,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        suite: Option<String>,
    },
    Batch {
        kind: BatchWaitKind,
        #[serde(rename = "ref")]
        reference: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum BatchWaitKind {
    Batch,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum WaitDuration {
    Human(String),
    Milliseconds(u64),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum TerminalWaitKind {
    Terminal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum TerminalWaitEvent {
    Exit,
    Output,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ChecksWaitKind {
    Checks,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ChecksWaitEvent {
    Settled,
    Verdict,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunItemPayload {
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub args_json: Option<serde_json::Value>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ScopedToolSnapshot {
    pub owner: cairn_db::scoped_tools::ToolOwner,
    pub uri: String,
    pub arguments: serde_json::Map<String, serde_json::Value>,
}

impl std::fmt::Debug for ScopedToolSnapshot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ScopedToolSnapshot")
            .field("uri", &self.uri)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub enum RunSpec {
    Shell {
        command: String,
        timeout: Option<u32>,
        args: Vec<String>,
        admission: Option<cairn_common::executor_protocol::StatedAdmission>,
    },
    Script {
        program: String,
        args: Vec<String>,
        timeout: Option<u32>,
        stdin: Option<String>,
        admission: Option<cairn_common::executor_protocol::StatedAdmission>,
    },
    McpCall(Box<McpCallSpec>),
    ResponseCall {
        response_id: String,
        project: Option<String>,
        args: serde_json::Value,
        timeout: Option<u32>,
        background: Option<bool>,
    },
    ModelDoor {
        door: cairn_common::run_contract::ModelDoor,
        args: serde_json::Value,
        timeout: Option<u32>,
    },
    ReplSend {
        slug: String,
        code: String,
        timeout: Option<u32>,
        lang: crate::callback::repl_lang::ReplLang,
    },
}

#[derive(Clone)]
pub struct McpCallSpec {
    pub server: String,
    pub tool: String,
    pub args: serde_json::Value,
    pub timeout: Option<u32>,
    pub background: Option<bool>,
    pub route: McpRoute,
}

#[derive(Clone)]
pub enum McpRoute {
    Gateway {
        credential_key: String,
        config: Box<McpServerConfig>,
    },
    MachineService {
        key: cairn_config::fleet::MachineServiceKey,
        machine: Option<String>,
    },
}

// WHY: no `Deserialize`; cells report `ProcessBatchItemOutcome`, and a second
// decoder here would silently diverge from the protocol's field names.
#[derive(Clone)]
pub struct ItemOutcome {
    pub header: String,
    pub body: String,
    pub succeeded: bool,
    pub exit_code: Option<i32>,
    pub ended: cairn_common::read::RunItemEnd,
    pub suspended: bool,
    pub images: Vec<ImageBlock>,
    pub tracked_modifications: Option<cairn_common::executor_protocol::TrackedModificationEvidence>,
    pub data: Option<serde_json::Value>,
    pub whole: bool,
}

impl From<cairn_common::executor_protocol::ProcessBatchItemOutcome> for ItemOutcome {
    fn from(outcome: cairn_common::executor_protocol::ProcessBatchItemOutcome) -> Self {
        Self {
            header: outcome.header,
            body: outcome.body,
            succeeded: outcome.succeeded,
            exit_code: outcome.exit_code,
            ended: process_ending(outcome.timed_out, outcome.stop.as_ref()),
            suspended: outcome.suspended,
            images: outcome
                .images
                .into_iter()
                .filter_map(|image| serde_json::from_value(image).ok())
                .collect(),
            tracked_modifications: outcome.tracked_modifications,
            data: None,
            whole: false,
        }
    }
}

pub fn process_ending(
    timed_out: bool,
    stop: Option<&cairn_common::executor_protocol::CommandStop>,
) -> cairn_common::read::RunItemEnd {
    use cairn_common::executor_protocol::CommandStop;
    use cairn_common::read::RunItemEnd;
    match stop {
        Some(CommandStop::Cancelled) => RunItemEnd::Cancelled,
        Some(_) => RunItemEnd::Killed,
        None if timed_out => RunItemEnd::TimedOut,
        None => RunItemEnd::Exited,
    }
}

impl ItemOutcome {
    pub(crate) fn take_anchored(&mut self) -> AnchoredText {
        AnchoredText::new(
            std::mem::take(&mut self.body),
            std::mem::take(&mut self.images),
        )
    }

    pub(crate) fn put_anchored(&mut self, anchored: AnchoredText) {
        (self.body, self.images) = anchored.into_parts();
    }

    #[doc(hidden)]
    pub fn status(&self) -> cairn_common::read::RunItemStatus {
        cairn_common::read::RunItemStatus {
            exit_code: self.exit_code,
            ended: self.ended,
            succeeded: self.succeeded,
        }
    }

    pub fn failed(header: String, body: impl Into<String>) -> Self {
        Self {
            header,
            body: body.into(),
            succeeded: false,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: Vec::new(),
            tracked_modifications: None,
            data: None,
            whole: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutputPayload {
    pub run_id: String,
    pub tool_use_id: String,
    pub chunk: String,
    pub stream: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunCompletePayload {
    pub run_id: String,
    pub tool_use_id: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckStatusPayload {
    pub(crate) run_id: String,
    pub(crate) tool_use_id: String,
    pub(crate) checks: Vec<CheckStatusEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) phase_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) phase_diagnostic: Option<String>,
}

pub use cairn_checks::board::CheckStatusEntry;

#[derive(Clone)]
pub struct ResolvedRunBatch {
    pub bucket_projection: Option<cairn_common::executor_protocol::ProcessBucketProjection>,
    pub scoped_tools: Vec<Option<ScopedToolSnapshot>>,
    pub output_owners: Vec<Option<cairn_uri::OutputOwner>>,
    pub request: crate::callback::types::McpCallbackRequest,
    pub run_context: Option<cairn_core_base::run_context::RunContext>,
    pub resolved: Vec<(String, Result<RunSpec, String>)>,
    pub tool_use_id: String,
    pub stop_on_error: bool,
    pub originally_sequential: bool,
    pub execution_residency: Option<cairn_common::executor_protocol::ResidencyFence>,
    pub node_scratch: Option<cairn_common::executor_protocol::NodeScratchGrant>,
    pub grant_widening: Option<cairn_common::executor_protocol::GrantWidening>,
}

pub fn build_slot_command_parts(
    resolved: &[(String, Result<RunSpec, String>)],
) -> (String, cairn_common::executor_protocol::CellCommandClass) {
    let display_command = resolved
        .iter()
        .map(|(header, _)| header.as_str())
        .collect::<Vec<_>>()
        .join(" && ");
    use cairn_common::executor_protocol::CellCommandClass;
    let classified = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { command, .. }) => Some(CellCommandClass::classify(command)),
            Ok(RunSpec::Script { program, args, .. }) => {
                Some(CellCommandClass::classify_direct(program, args))
            }
            _ => None,
        })
        .fold(CellCommandClass::Other, CellCommandClass::heavier);
    let command_class = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => {
                admission.and_then(|stated| stated.class)
            }
            _ => None,
        })
        .fold(classified, CellCommandClass::heavier);
    (display_command, command_class)
}
