//! Shared run-handler data types: batch payload shapes, the resolved-item spec,
//! per-item outcomes, the promoted-terminal marker, and streaming payloads.

use crate::config::mcp_servers::McpServerConfig;
use cairn_common::{
    executor_protocol::ExecutorSelector,
    read::{AnchoredText, ImageBlock},
};
use serde::{Deserialize, Serialize};

/// Payload for run tool from MCP server.
///
/// `run` is an ordered batch of invocations. Each item is either a shell
/// command (`command`) or a `cairn://` skill-script target (`target`).
/// Items run in parallel by default; `sequential` opts into ordered execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunPayload {
    /// The batch's items. Empty on a re-run call, whose `from` names the
    /// recorded batch whose items it runs.
    #[serde(default)]
    pub commands: Vec<RunItem>,
    /// Re-run a recorded batch: its handle. Expanded into `commands` and the
    /// inherited options before anything else reads the payload, and kept on
    /// the call's own payload so the call's identity is what it sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// A re-run's edits to the recorded items' `command`/`code` text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub patch: Vec<RunPatch>,
    /// A re-run's timeout for every recorded item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    /// Run items in input order instead of concurrently. Default false.
    #[serde(default)]
    pub sequential: Option<bool>,
    /// In sequential mode, abort remaining items after a failure. Default true.
    #[serde(default)]
    pub stop_on_error: Option<bool>,
    /// Commit all worktree changes once after the whole batch succeeds. Required
    /// when a successful worktree-bound run dirties the worktree; `^` amends.
    /// Without it, a run that dirties the worktree is restored to HEAD (see
    /// `run_commit_barrier`).
    #[serde(default)]
    pub commit_msg: Option<String>,
    /// Resolve this branch/ref to its head commit and run the batch in a leased
    /// verdict-only build slot. Cannot be combined with commit_msg.
    #[serde(default)]
    pub branch: Option<String>,
    /// Which machine this batch must run on, by public name or platform. An
    /// omitted selector runs in the job's execution home, or where the node's
    /// placement default names when it has one (`run::selector`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<ExecutorSelector>,
    /// Standing grants this batch cites by label (tenet 1531). Each must be
    /// held by the run's project (or the run itself); the batch lands on the
    /// grant's machine with exactly the grant's widening of its own fence.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<String>,
    /// What the caller stated about the admission of the whole batch, beside
    /// `commands` (cairn/9605), in the canonical shape
    /// `cairn_common::run_admission` reads it into. Present only when the batch
    /// has a process item, or re-runs one, and the statement says something.
    /// The resolver carries it onto the batch's process items
    /// (`StatedAdmission::carry_call`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmission>,
    /// A written reason for committing files that contain literal Git conflict
    /// markers. Absent (the default) means the commit barrier refuses the seal
    /// and leaves the tree intact; see `cairn_common::conflict_scaffolding`.
    #[serde(default)]
    pub conflict_markers_reason: Option<String>,
}

/// One edit a re-run applies to a recorded item's `command`/`code` text.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunPatch {
    pub old_string: String,
    pub new_string: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_all: Option<bool>,
    /// The 0-based item it edits; without it the edit must match in exactly
    /// one item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<usize>,
}

/// A single run invocation: exactly one of three kinds — a shell `command`, a
/// `target` (a `cairn://skills/<id>/scripts/<name>` or `cairn://mcp/...` URI),
/// or inline `code` (with a required `interpreter`). Inline code runs under the
/// identical process/env/fence/timeout/commit machinery as any other item.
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
    /// Inline source code to execute. Mutually exclusive with `command`/`target`;
    /// requires `interpreter`. Resolved to `bun -e <code>` (typescript/javascript),
    /// or python via `uv run -` (the script arrives on stdin so uv honors PEP 723
    /// inline deps and project deps), falling back to `python3 -c <code>` when uv
    /// is absent — a direct argv/stdin exec, no shell, no temp file.
    #[serde(default)]
    pub code: Option<String>,
    /// Whether the call waits for this item. Honoured by workflow, MCP-tool and
    /// response targets and ignored for any other item. For a workflow target
    /// (CAIRN-2487), `true` returns the workflow URI immediately and wakes the
    /// caller on completion. For an MCP-tool or response item, `true` answers
    /// the call at once with its batch's handle and the result arrives as a
    /// notice, and `false` waits (suspending past the window). An MCP-tool item
    /// that sets neither this nor `timeout` waits through the window and then
    /// goes to the background.
    #[serde(default)]
    pub background: Option<bool>,
    /// Language for an inline `code` item: `typescript`/`ts`, `javascript`/`js`
    /// (both via `bun`), or `python`/`py` (via `uv run -` when uv resolves, else
    /// `python3`). Required iff `code` is present; forbidden otherwise.
    #[serde(default)]
    pub interpreter: Option<String>,
    /// Route this item's inline `code` into a stateful REPL session (by slug)
    /// instead of a fresh process, so variables/imports/defs persist across
    /// `run` calls. Requires `code` + `interpreter` (which must match the REPL's
    /// language); rejects `command`/`target`/`payload`. An item without `repl`
    /// is unchanged. Create the REPL first with
    /// `write cairn:~/repl/<slug> {interpreter:"python", deps:["pandas"]}`. Create the session first with
    /// `write cairn:~/repl/<slug> {interpreter:"python", deps:["pandas"]}`.
    #[serde(default)]
    pub repl: Option<String>,
    /// Suspend the owning turn until the condition fires. A wait item must be
    /// the sole item in its batch and cannot carry batch execution options.
    #[serde(default, rename = "waitFor")]
    pub wait_for: Option<WaitFor>,
    /// What the caller stated about the admission of work this item runs out
    /// of Cairn's sight, already read into its canonical shape by
    /// `cairn_common::run_admission` (cairn/8888). Present only on a process
    /// item that states something.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmission>,
}

/// A run call's or item's `admission` in canonical form: a class by wire
/// name, a floor in bytes, and `exclusive` only when true.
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
    /// The statement as it travels on a process item.
    pub fn stated(self) -> cairn_common::executor_protocol::StatedAdmission {
        cairn_common::executor_protocol::StatedAdmission {
            class: self.class,
            memory_bytes: self.memory,
            exclusive: self.exclusive,
            companion_group: None,
        }
    }
}

/// Ad-hoc, one-shot wait condition owned by the originating `run` tool call.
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
        // Serializes back to the shape the model sends, in lockstep with
        // cairn-cmd's `WaitForInput`: without the skip, an absent phrase came
        // back out as an explicit null.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phrase: Option<String>,
    },
    /// A node's project check lanes reaching a state nothing will move further.
    /// The condition an orchestrator waiting to merge a child's PR actually
    /// holds, which before this was reachable only as a blind duration sleep
    /// followed by a re-read (CAIRN-3437).
    Checks {
        kind: ChecksWaitKind,
        #[serde(rename = "ref")]
        reference: String,
        on: ChecksWaitEvent,
        /// The single suite an `on:"verdict"` wait watches. Absent for
        /// `on:"settled"`, and skipped on the way back out for the same reason
        /// the terminal phrase is.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        suite: Option<String>,
    },
    /// A run batch settling, named by the handle a detached or backgrounded
    /// call answered with (`cairn:~/batches/3`, any node's or task's batch
    /// address, or the project request address). A batch only ever settles,
    /// so there is no `on`.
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
    /// Every applicable lane of the node has stopped moving.
    Settled,
    /// One named suite has stopped moving.
    Verdict,
}

/// Structured args for a run item's target.
///
/// `args` carries positional arguments for a skill-script target. `args_json`
/// carries the named-argument object for an MCP tool call
/// (`cairn://mcp/<server>/<tool>`), passed through to the server's `tools/call`.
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

/// A resolved, ready-to-execute run item.
#[derive(Clone)]
pub enum RunSpec {
    /// A shell command run through `bash -c` (or `cmd /c` on Windows).
    Shell {
        command: String,
        timeout: Option<u32>,
        args: Vec<String>,
        /// What the item's caller stated about its admission (cairn/8888).
        admission: Option<cairn_common::executor_protocol::StatedAdmission>,
    },
    /// A resolved skill script: interpreter program + full argv (script path
    /// included), executed directly (not through a shell).
    Script {
        program: String,
        args: Vec<String>,
        timeout: Option<u32>,
        /// Bytes to feed on the child's stdin, then close (EOF). `Some(code)`
        /// only for inline python's `uv run -` (uv reads the script from stdin
        /// so it can parse PEP 723 inline metadata that `-c` would skip); `None`
        /// for every other Script (skill scripts, `bun -e`, the `python3 -c`
        /// fallback), which leave stdin inherited.
        stdin: Option<String>,
        /// What the item's caller stated about its admission (cairn/8888).
        admission: Option<cairn_common::executor_protocol::StatedAdmission>,
    },
    /// A proxied MCP `tools/call` (`cairn://mcp/<server>/<tool>`). Not a
    /// process exec — dispatched through the host `McpGateway`, to a configured
    /// server or to one machine of a machine service. Boxed because its config
    /// payload is far larger than the other variants.
    McpCall(Box<McpCallSpec>),
    /// A named, tool-free Response completion executed on the host.
    ResponseCall {
        response_id: String,
        project: Option<String>,
        args: serde_json::Value,
        timeout: Option<u32>,
        /// The item's `background` ([`RunItem::background`]).
        background: Option<bool>,
    },
    /// A cairn-models verb called with a named model through its door
    /// (`cairn://models/<verb>`), executed on the host. `args` is the item's
    /// `payload.args_json`, parsed into the door's request when the item runs.
    ModelDoor {
        door: cairn_common::run_contract::ModelDoor,
        args: serde_json::Value,
        timeout: Option<u32>,
    },
    /// Inline `code` routed into a live stateful REPL session by slug, rather
    /// than a fresh process. Not a process exec — the code is written to the
    /// eval-server's persistent stdin and one framed response is awaited.
    ReplSend {
        slug: String,
        code: String,
        timeout: Option<u32>,
        lang: crate::callback::repl_lang::ReplLang,
    },
}

/// Resolved payload for a proxied MCP `tools/call`.
#[derive(Clone)]
pub struct McpCallSpec {
    /// The server's configured name, as the agent addressed it
    /// (`cairn://mcp/<server>/<tool>`). Distinct from `credential_key`, which a
    /// project-scoped server prefixes with its project path: the name is what
    /// composes an address the agent can read back, the key is what unlocks the
    /// connection.
    pub server: String,
    pub tool: String,
    pub args: serde_json::Value,
    pub timeout: Option<u32>,
    /// The item's `background` ([`RunItem::background`]).
    pub background: Option<bool>,
    /// How the call reaches its server.
    pub route: McpRoute,
}

/// How a proxied MCP call reaches its server.
#[derive(Clone)]
pub enum McpRoute {
    /// A configured server, through one pooled gateway connection.
    Gateway {
        credential_key: String,
        /// The server's **authored** configuration, `${VAR}` references
        /// intact. Expanded through the credential broker immediately before
        /// the gateway call, so a resolved credential exists for the duration
        /// of one call rather than for the life of a batch that may also be
        /// cloned, suspended, and persisted.
        config: Box<McpServerConfig>,
    },
    /// A machine service, through the resident on one machine. `machine` is
    /// `None` until the callback host routes the batch, which
    /// happens before any item runs.
    MachineService {
        key: cairn_config::fleet::MachineServiceKey,
        machine: Option<String>,
    },
}

/// Per-item execution result used to compose the batch output.
///
/// This is the runner's in-memory composition type, not a wire shape. Items
/// executed in a cell arrive as [`ProcessBatchItemOutcome`] and are converted
/// below; deriving `Deserialize` here instead would put a second, silently
/// diverging decoder on the protocol's field names.
#[derive(Clone)]
pub struct ItemOutcome {
    /// Header shown above this item's output (`=== <header> ===`): the command
    /// or the skill-script target URI.
    pub header: String,
    pub body: String,
    pub succeeded: bool,
    /// Its process's exit code; `None` for an item with no process.
    pub exit_code: Option<i32>,
    /// How it ended. Everything that is not a process ends `Exited`: it ran
    /// to its own answer, and `succeeded` says whether that answer was good.
    pub ended: cairn_common::read::RunItemEnd,
    /// The item durably suspended on a worktree-fence approval; the whole batch
    /// re-runs on resume. Carried so `handle_run` can surface the suspend marker.
    pub suspended: bool,
    /// Image content blocks this item produced: an external MCP `tools/call`, or
    /// `cairn://models/image`. Each one's `at` is a byte offset into `body`. The
    /// composer carries them into the run envelope in place, so the transport
    /// edge delivers them as real image content blocks where they belong.
    pub images: Vec<ImageBlock>,
    pub tracked_modifications: Option<cairn_common::executor_protocol::TrackedModificationEvidence>,
    /// The item's typed result, carried whole to programmatic callers in the
    /// run envelope's `data` while `body` is what the agent reads. Only a
    /// model door sets it.
    pub data: Option<serde_json::Value>,
    /// The composer carries `body` whole, outside the run result's text cap,
    /// because the item is a model door whose reply a caller reads as data
    /// ([`ModelDoor::exempt_from_text_cap`]).
    ///
    /// [`ModelDoor::exempt_from_text_cap`]: cairn_common::run_contract::ModelDoor::exempt_from_text_cap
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

/// How a process item ended, from what its executor reported: a stop the
/// executor made outranks the timeout, which outranks the exit.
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
    /// This item's body with its images placed in it, for an edit that must
    /// keep them in place. Both fields stay empty until [`Self::put_anchored`]
    /// returns them.
    pub(crate) fn take_anchored(&mut self) -> AnchoredText {
        AnchoredText::new(
            std::mem::take(&mut self.body),
            std::mem::take(&mut self.images),
        )
    }

    pub(crate) fn put_anchored(&mut self, anchored: AnchoredText) {
        (self.body, self.images) = anchored.into_parts();
    }

    /// This item's typed status, as the run envelope carries it.
    pub(crate) fn status(&self) -> cairn_common::read::RunItemStatus {
        cairn_common::read::RunItemStatus {
            exit_code: self.exit_code,
            ended: self.ended,
            succeeded: self.succeeded,
        }
    }

    /// A failed item carrying `header` and `body`, with no image blocks — the
    /// common shape for every error / denial / spawn-failure path.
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

/// Event payload for real-time run output streaming.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutputPayload {
    pub run_id: String,
    pub tool_use_id: String,
    pub chunk: String,
    /// `"stdout"` or `"stderr"`, whose chunks append; or `"progress"`, an
    /// MCP-tool item's live line, whose chunk replaces the last
    /// (`mcp_progress`).
    pub stream: String,
    /// When the item started (Unix milliseconds); set on `"progress"` only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_ms: Option<i64>,
}

/// Event payload for run command completion.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunCompletePayload {
    pub run_id: String,
    pub tool_use_id: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
}

/// Event payload for the live `when:write` check status line: a full snapshot of
/// the planned checklist, re-emitted on every state transition. Snapshots (not
/// deltas) keep the frontend stateless and self-healing — the latest snapshot for
/// a `tool_use_id` wins, and a missed event never leaves the line inconsistent.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckStatusPayload {
    pub(crate) run_id: String,
    /// The committing call id (base, no `:check-` suffix). The frontend derives
    /// each check's live-tail stream key as `"{toolUseId}:check-{index}"`.
    pub(crate) tool_use_id: String,
    pub(crate) checks: Vec<CheckStatusEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) phase_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) phase_diagnostic: Option<String>,
}

/// One check's live status within a [`CheckStatusPayload`] snapshot.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckStatusEntry {
    /// Stable index; the frontend derives `"{toolUseId}:check-{index}"` from it to
    /// find this check's live output tail.
    pub(crate) index: usize,
    pub(crate) name: String,
    /// `"pending"` | `"running"` | `"passed"` | `"failed"` | `"unverified"`.
    /// `"unverified"` is terminal without a verdict: the check was never
    /// attempted, for example because its executor pin is unknown.
    pub(crate) state: String,
    /// The same annotation vocabulary as the final tool-result summary
    /// (`summary_annotation`): `"12 tests"` | `"4.1s"` | `"cached"` |
    /// `"2 of 40 failed, exit 101"` … `None` while pending or running.
    pub(crate) annotation: Option<String>,
    /// True when this terminal verdict was reused rather than run for this commit.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) cached: bool,
    /// When this entry last changed state, in Unix milliseconds, so a running
    /// lane can say how long it has been running. `None` until the first
    /// transition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) since_unix_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `WaitFor` must serialize back to the shape the model sends, so a
    /// round-trip through JSON is lossless in both directions. Correlation no
    /// longer depends on this (it compares parsed values), but an absent
    /// optional re-emitted as an explicit null is the kind of asymmetry that
    /// silently broke it before.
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

    /// A cell item's exit code and how it ended survive the conversion as
    /// types: an exit, a timeout at its bound, and an executor's cancel.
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

    /// A cell reports its batch as `ProcessBatchItemOutcome` JSON, which is
    /// camelCase. Decoding it into a look-alike struct with snake_case field
    /// names is silent — the fields simply arrive as `None` — so this pins the
    /// conversion rather than the field list.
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
    /// Preregistered output owners, aligned with `resolved`; the owner retains the original item index.
    pub output_owners: Vec<Option<cairn_uri::OutputOwner>>,
    pub request: crate::callback::types::McpCallbackRequest,
    pub run_context: Option<cairn_core_base::run_context::RunContext>,
    pub resolved: Vec<(String, Result<RunSpec, String>)>,
    pub tool_use_id: String,
    pub stop_on_error: bool,
    pub originally_sequential: bool,
    /// The job's execution home, when this batch is an agent job's. The batch
    /// then runs as processes inside that lease rather than in a cell of its
    /// own, which is what puts it in the same place as the job's terminals.
    pub execution_residency: Option<cairn_common::executor_protocol::ResidencyFence>,
    /// The node scratch this batch's `$TMPDIR` is, wherever it lands.
    pub node_scratch: Option<cairn_common::executor_protocol::NodeScratchGrant>,
    /// The widening of the standing grants this batch cites, if any.
    pub grant_widening: Option<cairn_common::executor_protocol::GrantWidening>,
}

/// The command label and class a slot-bound batch's `CellRequest` carries.
///
/// The label is the items' headers, the agent's descriptions when it gave them,
/// because the label is what the queue and the desktop show. It is never an
/// executable command line: the executor runs, and classifies its dependency
/// catalog from, the batch's items (`cairn_exec::dependency_catalog_launch`).
/// The class alone is judged from the executable commands, since it is a
/// placement input the label cannot answer.
pub fn build_slot_command_parts(
    resolved: &[(String, Result<RunSpec, String>)],
) -> (String, cairn_common::executor_protocol::CellCommandClass) {
    let display_command = resolved
        .iter()
        .map(|(header, _)| header.as_str())
        .collect::<Vec<_>>()
        .join(" && ");
    use cairn_common::executor_protocol::{direct_command_text, CellCommandClass};
    // Inline code is classified by its program alone: its body is code, not
    // a command line, so text inside it never names a class. A caller whose
    // code compiles says so with `admission.class`, which only raises.
    let executable_command = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { command, .. }) => Some(command.clone()),
            Ok(RunSpec::Script { program, args, .. }) => Some(direct_command_text(program, args)),
            Ok(
                RunSpec::McpCall(_)
                | RunSpec::ResponseCall { .. }
                | RunSpec::ModelDoor { .. }
                | RunSpec::ReplSend { .. },
            )
            | Err(_) => None,
        })
        .collect::<Vec<_>>()
        .join(" && ");
    let classified = CellCommandClass::classify(if executable_command.is_empty() {
        &display_command
    } else {
        &executable_command
    });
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
