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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub patch: Vec<RunPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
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
    pub admission: Option<RunAdmission>,
    #[serde(default)]
    pub conflict_markers_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunPatch {
    pub old_string: String,
    pub new_string: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
            companion_group: None,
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

    pub(crate) fn status(&self) -> cairn_common::read::RunItemStatus {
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

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckStatusEntry {
    pub(crate) index: usize,
    pub(crate) name: String,
    pub(crate) state: String,
    pub(crate) annotation: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) cached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) since_unix_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_for_round_trips_through_the_json_the_model_sends() {
        for wire in [
            serde_json::json!({"duration":"3m"}),
            serde_json::json!({"duration":25}),
            serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/tests","on":"exit"}),
            serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/dev","on":"output","phrase":"ready"}),
            serde_json::json!({"kind":"checks","ref":"cairn://p/cairn/3427/1/builder/checks","on":"settled"}),
            serde_json::json!({"kind":"checks","ref":"cairn:~/checks","on":"verdict","suite":"rust-tests"}),
            serde_json::json!({"kind":"batch","ref":"cairn:~/batches/3"}),
        ] {
            let parsed: WaitFor = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(&parsed).unwrap(), wire);
        }
    }

    #[test]
    fn cell_item_status_is_typed_from_the_wire() {
        use cairn_common::executor_protocol::{CommandStop, ProcessBatchItemOutcome};
        use cairn_common::read::RunItemEnd;
        let wire = |exit_code: Option<i32>, timed_out: bool| -> ProcessBatchItemOutcome {
            serde_json::from_value(serde_json::json!({
                "header": "cmd", "body": "", "succeeded": false, "suspended": false,
                "exitCode": exit_code, "timedOut": timed_out,
                "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
            }))
            .unwrap()
        };

        let exited = ItemOutcome::from(wire(Some(1), false)).status();
        assert_eq!(exited.exit_code, Some(1));
        assert_eq!(exited.ended, RunItemEnd::Exited);
        assert!(!exited.succeeded);

        let timed_out = ItemOutcome::from(wire(None, true)).status();
        assert_eq!(timed_out.ended, RunItemEnd::TimedOut);

        let mut cancelled = wire(Some(143), false);
        cancelled.stop = Some(CommandStop::Cancelled);
        assert_eq!(
            ItemOutcome::from(cancelled).status().ended,
            RunItemEnd::Cancelled
        );
    }

    #[test]
    fn cell_batch_outcome_conversion_preserves_tracked_modifications() {
        use cairn_common::executor_protocol::{
            ProcessBatchItemOutcome, TrackedModificationEvidence,
        };

        let wire = ProcessBatchItemOutcome {
            teardown: None,
            header: "bun dev".into(),
            body: "listening".into(),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: None,
            timed_out: true,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: None,
            peak_process: None,
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: Some(TrackedModificationEvidence {
                paths: vec!["src/lib.rs".into()],
                files_changed: 1,
                lines_added: 2,
                lines_deleted: 1,
                index_restore_failure: None,
            }),
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            toolchain_fingerprint: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        };

        let encoded = serde_json::to_string(&vec![wire]).unwrap();
        let decoded: Vec<ProcessBatchItemOutcome> = serde_json::from_str(&encoded).unwrap();
        let outcome = ItemOutcome::from(decoded.into_iter().next().unwrap());

        assert_eq!(outcome.header, "bun dev");
        assert!(outcome.succeeded);
        assert_eq!(
            outcome
                .tracked_modifications
                .expect("tracked modifications must survive the cell boundary")
                .paths,
            vec!["src/lib.rs".to_string()]
        );
    }

    #[test]
    fn run_payload_deserializes_batch_shape() {
        let payload: RunPayload = serde_json::from_value(serde_json::json!({
            "commands": [
                { "command": "echo hi", "description": "greet" },
                { "target": "cairn://skills/ui/scripts/check.sh", "payload": { "args": ["--fast"] } }
            ],
            "sequential": true,
            "commit_msg": "done"
        }))
        .unwrap();
        assert_eq!(payload.commands.len(), 2);
        assert_eq!(payload.sequential, Some(true));
        assert_eq!(payload.commit_msg.as_deref(), Some("done"));
        assert_eq!(payload.commands[0].command.as_deref(), Some("echo hi"));
        assert_eq!(
            payload.commands[1].target.as_deref(),
            Some("cairn://skills/ui/scripts/check.sh")
        );
        assert_eq!(
            payload.commands[1].payload.as_ref().unwrap().args,
            vec!["--fast".to_string()]
        );
    }
}

#[derive(Clone)]
pub struct ResolvedRunBatch {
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
