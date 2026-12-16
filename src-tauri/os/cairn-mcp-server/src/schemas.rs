//! Input and data types for the cairn-cmd MCP tools: the lenient `ChangeInput`
//! carrier, the `read`/`run` inputs, and the agent-info descriptor. Pure data
//! plus raw run-input validation; no I/O.
use serde::{Deserialize, Serialize};

/// One change item as received from the MCP client.
///
/// Every field is optional and `skip_serializing_if` so serde never hard-rejects
/// a malformed item before `write()` runs: control always reaches our own
/// validator, which owns the friendly error text. The advertised contract (the
/// manual `JsonSchema` on `ChangeInput`) still marks `target`/`mode` required —
/// the schema guides the model; the lenient struct is the runtime gate.
///
/// Scope: `#[serde(default)]` only supplies the default when a field is *absent*
/// or null, so this disambiguates the absent/null `changes` case (the reported
/// `-32602` symptom). A present-but-wrong-typed `changes` (e.g. a string, or an
/// item that isn't an object) still fails rmcp deserialization before `write()`;
/// cairn-core's `handle_write` runs the same validator on the raw `Value` and
/// catches those shapes authoritatively.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeItemInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

/// Input for canonical change tool.
/// Manual JsonSchema impl to produce a flat, inline schema without $ref.
///
/// Fields are lenient (see `ChangeItemInput`). A genuinely-absent `changes`
/// stays absent on re-serialization (`skip_serializing_if`), so the validator
/// can emit a precise "required and not present" message instead of the opaque
/// rmcp `-32602 missing field 'changes'`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<Vec<ChangeItemInput>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_msg: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atomic: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_markers_reason: Option<String>,
}

impl schemars::JsonSchema for ChangeInput {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ChangeInput".into()
    }
    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        serde_json::from_value::<schemars::Schema>(serde_json::json!({
            "type": "object",
            "required": ["changes"],
            "properties": {
                "changes": {
                    "description": "Ordered mutations to apply. By default, matching items apply and failures are reported per item; set atomic:true to stop at the first apply failure.",
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["target", "mode"],
                        "properties": {
                            "target": {
                                "type": "string",
                                "description": "File URI like file:src/lib.rs (worktree-relative) or file:/abs/path, or a canonical cairn://p/... resource URI"
                            },
                            "mode": {
                                "type": "string",
                                "enum": ["create", "append", "patch", "unified_patch", "replace", "delete", "rename", "apply", "revert"],
                                "description": "Mutation mode. Use unified_patch for native *** Begin Patch envelopes on file: targets, rename for an ast-grep-backed structural identifier rename on a file: target, apply only with the apply_uri from a pending preview, and revert only as a sole bare-file: item naming an immutable commit. Unsupported target/mode pairs fail explicitly."
                            },
                            "payload": {
                                "type": "object",
                                "description": "Structured payload carrying this item's keys for file and resource targets alike. File targets: create/replace/append take {content}; patch takes {diff} OR {old_string, new_string} (optional {replace_all}); unified_patch takes {patch} containing a native *** Begin Patch envelope; delete needs no payload; rename takes {new_name, and exactly one of old_name | symbol_at}; revert takes exactly {commit}, where commit is the full immutable commit object ID. Revert requires bare file:, must be the sole change, always creates a new child commit, and does not support preview or atomic:false. Resource targets carry keys like {title} or {content}; read the target URI for its exact payload keys.",
                                "additionalProperties": true
                            }
                        }
                    }
                },
                "commit_msg": {
                    "type": "string",
                    "description": "Git commit message. REQUIRED when the batch contains any file-target change (the edits are committed so they survive worktree cleanup); omit it for resource-only batches. Use '^' to commit with the previous commit's description instead of a new one; on an agent branch this always creates a new commit, and the previous commit is never rewritten in place. Without a commit_msg, a batch that dirties the worktree is restored to HEAD."
                },
                "preview": {
                    "type": "boolean",
                    "description": "When true, validate and compute the change report without applying side effects. Apply later with a single change item using mode=apply and the returned apply_uri."
                },
                "atomic": {
                    "type": "boolean",
                    "description": "Apply-phase atomicity opt-in. Default false applies every item whose anchor matches, reports per-item failures, and commits only files that applied. true preserves fail-fast behavior."
                },
                "conflict_markers_reason": {
                    "type": "string",
                    "description": "A short written reason for committing content that contains literal Git conflict markers (lines starting `<<<<<<<`/`=======`/`>>>>>>>`); without it such a commit is REFUSED. Only for a deliberate literal example in documentation or a test fixture; the reason is recorded with the commit."
                }
            }
        }))
        .unwrap()
    }
}

/// Input for the always-array read tool.
///
/// `paths` is a non-empty list of self-contained target URIs. All per-target
/// scoping (`offset`, `limit`, `glob`, `grep`, `issue_history`, `branch`) rides in each
/// URI's query string (e.g. `file:x.rs?offset=10&limit=20`,
/// `cairn:~/diff?view=patch&file=src/lib.rs`). There is no top-level offset/limit:
/// they are meaningless across N targets, and query-string scoping is the one
/// canonical per-target mechanism.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ReadFileInput {
    /// One or more targets to read, applied in order. Each is a canonical file
    /// URI (`file:...`, bare `file:` for the worktree root), a Cairn resource URI (`cairn://...`), or a
    /// web/PDF URL. Append `?key=value&...` to a URI for per-target scoping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paths: Option<Vec<String>>,
    /// Instead of paths: an async JavaScript or TypeScript body with read-only Cairn bindings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js: Option<String>,
}

impl<'de> Deserialize<'de> for ReadFileInput {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct PathsInput {
            paths: Vec<String>,
        }
        let input = serde_json::Value::deserialize(deserializer)?;
        match cairn_common::js_call::source(&input).map_err(serde::de::Error::custom)? {
            Some(js) => Ok(Self {
                paths: None,
                js: Some(js.to_owned()),
            }),
            None => serde_json::from_value::<PathsInput>(input)
                .map(|input| Self::for_paths(input.paths))
                .map_err(serde::de::Error::custom),
        }
    }
}

impl ReadFileInput {
    pub fn for_paths(paths: Vec<String>) -> Self {
        Self {
            paths: Some(paths),
            js: None,
        }
    }
}

/// Validate a normalized view without replacing the original wire input. A
/// locally refused call has no host reply, so its notes belong on this error;
/// a valid call keeps its raw keys for the host to normalize and report.
pub fn validate_raw_run_input(raw: &serde_json::Value) -> Result<(), String> {
    if cairn_common::js_call::source(raw)?.is_some() {
        return Ok(());
    }
    let (normalized, adjustments) = cairn_common::run_grammar::normalize_run_input(raw)?;
    let result = serde_json::from_value::<RunInput>(normalized)
        .map_err(|error| error.to_string())
        .and_then(|input| validate_normalized_run_input(&input));
    result.map_err(|error| cairn_common::adjustment::with_summary(error, &adjustments))
}

fn validate_normalized_run_input(input: &RunInput) -> Result<(), String> {
    if input.from.is_some() {
        if !input.commands.is_empty() {
            return Err("a run call takes `commands` or `from`, never both: `from` re-runs a recorded batch's own items (edit them with `patch`), and `commands` names new ones".to_string());
        }
        for (i, edit) in input.patch.iter().enumerate() {
            if edit.old_string.is_empty() {
                return Err(format!(
                    "patch[{i}].old_string is empty; name the text to replace"
                ));
            }
        }
        if let Some(executor) = &input.executor {
            validate_executor_selector(executor)?;
        }
        return Ok(());
    }
    if !input.patch.is_empty() || input.timeout.is_some() {
        return Err("`patch` and a call-level `timeout` go only beside `from`, which names the recorded batch they edit; on a new batch, put `timeout` on each item".to_string());
    }
    if input.commands.is_empty() {
        return Err("`commands` must contain at least one item, or `from` must name a recorded batch to re-run".to_string());
    }
    if input.commands.iter().any(|item| item.wait_for.is_some()) {
        if input.commands.len() != 1 {
            return Err("a waitFor item must be the only item in its run batch".to_string());
        }
        if input.branch.is_some() || input.commit_msg.is_some() {
            return Err("a waitFor run cannot use branch or commit_msg".to_string());
        }
        if input.sequential.is_some() || input.stop_on_error.is_some() {
            return Err("a waitFor run cannot use sequential or stop_on_error".to_string());
        }
        let item = &input.commands[0];
        if item.command.is_some()
            || item.target.is_some()
            || item.code.is_some()
            || item.repl.is_some()
            || item.payload.is_some()
            || item.interpreter.is_some()
            || item.timeout.is_some()
            || item.background.is_some()
        {
            return Err("a waitFor item cannot include command, target, code, repl, payload, interpreter, timeout, or background".to_string());
        }
        return Ok(());
    }
    for (i, item) in input.commands.iter().enumerate() {
        // A `repl` key routes inline `code` into a live REPL session; it requires
        // `code` + `interpreter` and rejects `command`/`target`. Kept in lockstep
        // with cairn-core's `resolve_repl_send`.
        if item.repl.is_some() {
            if item.command.is_some() || item.target.is_some() {
                return Err(format!(
                    "commands[{i}] has `repl` with `command` or `target`; a REPL send takes inline `code` only"
                ));
            }
            if item.code.is_none() {
                return Err(format!(
                    "commands[{i}] has `repl` but no `code`; a REPL send evaluates inline `code`"
                ));
            }
            if item.interpreter.is_none() {
                return Err(format!(
                    "commands[{i}] has `repl` but no `interpreter`; set it to the REPL's language (python)"
                ));
            }
        }
        // Exactly one of `command` / `target` / `code`. Kept in lockstep with
        // cairn-core's `resolve_run_item` so a headless caller that bypasses
        // cairn-cmd gets the same three-way exclusivity message.
        let present: Vec<&str> = [
            item.command.as_deref().map(|_| "command"),
            item.target.as_deref().map(|_| "target"),
            item.code.as_deref().map(|_| "code"),
        ]
        .into_iter()
        .flatten()
        .collect();
        match present.as_slice() {
            [] => {
                return Err(format!(
                    "commands[{i}] has none of `command`, `target`, or `code`; provide exactly one"
                ));
            }
            [first, second, ..] => {
                return Err(format!(
                    "commands[{i}] has both `{first}` and `{second}`; provide exactly one of `command`, `target`, or `code`"
                ));
            }
            _ => {}
        }
        // `code` requires an `interpreter`, and `interpreter` is only valid with
        // inline `code`.
        if item.code.is_some() && item.interpreter.is_none() {
            return Err(format!(
                "commands[{i}] has `code` but no `interpreter`; set `interpreter` to one of: typescript (ts), javascript (js), python (py)"
            ));
        }
        if item.interpreter.is_some() && item.code.is_none() {
            return Err(format!(
                "commands[{i}] has `interpreter` but no `code`; `interpreter` is only valid with inline `code`"
            ));
        }
        // `payload` is meaningless for inline code — reject it at the front door so
        // this edge matches cairn-core's `resolve_code_spec` (both refuse it).
        if item.code.is_some() && item.payload.is_some() {
            return Err(format!(
                "commands[{i}] has both `code` and `payload`; inline code takes no payload"
            ));
        }
    }
    let mut placements = std::collections::BTreeSet::new();
    for item in &input.commands {
        if item.repl.is_some() {
            placements.insert("REPL");
        } else if item
            .target
            .as_deref()
            .is_some_and(|target| target.starts_with("cairn://mcp/"))
        {
            placements.insert("MCP gateway");
        } else {
            placements.insert("tree-bound");
        }
    }
    if placements.len() > 1 {
        return Err(
            "a run batch may not mix tree-bound shell/inline/skill items with MCP-target or REPL items; split them into separate run calls"
                .to_string(),
        );
    }
    if let Some(executor) = &input.executor {
        validate_executor_selector(executor)?;
    }
    Ok(())
}

/// A selector that asks for nothing, or for two contradictory things, is a
/// caller error rather than a request to interpret.
fn validate_executor_selector(selector: &RunExecutorSelectorInput) -> Result<(), String> {
    if selector.name.is_some() && selector.os.is_some() {
        return Err(
            "`executor` states `name` or `os`, never both: naming a machine already settles its platform. Read cairn://executors for the names available"
                .to_string(),
        );
    }
    if selector.name.is_none() && selector.os.is_none() && selector.required_toolchains.is_empty() {
        return Err(
            "`executor` must state at least one of `name`, `os`, or `requiredToolchains`. Read cairn://executors for the names available"
                .to_string(),
        );
    }
    Ok(())
}

/// The MCP edge publishes the canonical schema but forwards the exact input.
/// Parsing modeled fields here would discard or reject keys before the host
/// can normalize them and report its adjustments on the actual execution reply.
#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
pub struct RawRunInput(pub serde_json::Value);

impl schemars::JsonSchema for RawRunInput {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "RawRunInput".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // MCP requires the root object itself, not a reference to its definition.
        RunInput::json_schema(generator)
    }
}

/// Input for run tool: an ordered batch of invocations.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunInput {
    /// Instead of commands or from: an async JavaScript or TypeScript body.
    /// Apply command or replay options to a nested cairn.run call, not here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js: Option<String>,
    /// Ordered list of invocations. Each item is exactly one of three shapes: a
    /// shell `command`, inline `code` (with an `interpreter`), or a `target`
    /// skill-script/MCP URI. Must contain at least one item. A batch may not mix
    /// tree-bound items (shell, inline code, skill scripts) with MCP gateway or
    /// REPL items; split different placement classes into separate run calls.
    /// Omit it when `from` names a recorded batch to re-run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<RunItemInput>,
    /// Re-run a recorded batch instead of naming `commands`: its handle, such
    /// as `cairn:~/batches/5`, another node's or task's `.../batches/<n>`. The
    /// new batch runs the recorded items (edited by `patch`) and inherits the
    /// recorded `executor`, `branch`, `sequential`, `stop_on_error`, `grants`
    /// and `admission` unless this call names them; `commit_msg` and
    /// `conflict_markers_reason` apply only when this call passes them. The
    /// source batch is untouched and keeps running if it still is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Only with `from`: edits applied in order to the recorded items'
    /// `command`/`code` text. Each edit must match in exactly one item, or
    /// name it with `item` (0-based). A failed edit refuses the whole call
    /// and nothing runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub patch: Vec<RunPatchInput>,
    /// Only with `from`: the timeout (ms) every re-run item gets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    /// Run items in input order instead of concurrently (default: false = parallel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequential: Option<bool>,
    /// In sequential mode, abort remaining items after a failure (default: true).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_on_error: Option<bool>,
    /// Commit message for a worktree-bound batch that leaves tracked changes.
    /// Commits them once when the batch settles, whatever its items' exit
    /// codes: a failed item does not prevent the commit, and the result then
    /// leads with the failure and names the commit that landed. Run checks
    /// without commit_msg when a verdict must come first. Use "^" to amend the
    /// previous commit. Without a commit_msg, a managed batch's changes are
    /// discarded rather than published. Cannot be combined with branch.
    #[serde(
        rename = "commit_msg",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub commit_msg: Option<String>,
    /// Run the batch against another revision — a branch name, a commit, or a
    /// node URI — to tell a regression from a failure already on the base.
    /// Verdict-only: tracked writes persist across its items and are discarded
    /// once when the batch ends, and commit_msg, MCP, and REPL items are
    /// rejected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Which machine runs this batch: `{name}` for one executor by its public
    /// name, or `{os}` for any machine on that platform, optionally refined by
    /// `requiredToolchains`. The batch runs on a machine that satisfies it or is
    /// refused naming what prevents it, never quietly elsewhere. It sits beside
    /// `commands` (one batch runs on one machine). An item-level selector moves
    /// here when every item supplies the same value; conflicting selectors
    /// require separate calls. Every result names the machine the batch ran on.
    /// Read cairn://executors for the names, platforms, and toolchains
    /// available. Omit unless the batch must land somewhere specific. When the
    /// node declared a default (`write cairn:~ patch {executor:{...}}`), an
    /// omitted selector inherits it and the first line says `(node default)`;
    /// this field overrides it for one call. On a batch of machine-service MCP
    /// calls (such as `cairn://mcp/axon/<tool>`) `{name}` or `{os}` chooses
    /// which machine serves them: required when several machines serve the
    /// server, optional when one does, and never taken from the node default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<RunExecutorSelectorInput>,
    /// Standing grants this batch cites by label (`["sgpd-rig"]`): a host
    /// login or a signed-in tool your project holds, listed at `cairn://grants?view=reach`.
    /// The batch runs on the grant's machine with that reach added to your own
    /// fence, with no card. A label your project does not hold, a revoked one,
    /// or an `executor` naming another machine is refused, naming why.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<String>,
    /// What Cairn cannot see inside inline code or a script, stated once for
    /// the whole batch: `memory` is a floor (`"19GiB"` or bytes) over what
    /// Cairn has learned, `class` names the hidden work and only raises what
    /// the commands classify as, and `exclusive` holds the machine alone and
    /// delays other agents' compile work, so never state it for work Cairn
    /// already sees, such as a visible `cargo` command. Applies only when the
    /// batch has a `command`, inline `code` or skill-script item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmissionInput>,
    /// A short written reason for committing files that contain literal Git
    /// conflict markers; without it such a commit is REFUSED and the working
    /// tree left intact. Only for a deliberate literal example in documentation
    /// or a test fixture; the reason is recorded with the commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_markers_reason: Option<String>,
    /// Unmodeled keys retained when typed callers validate a run. The shared
    /// normalizer maps a key only when it has one meaning, otherwise refuses it
    /// by location. MCP transport uses RawRunInput to retain the original shape
    /// even before these fields can be parsed. Not part of the published schema.
    #[serde(flatten)]
    #[schemars(skip)]
    pub(crate) unknown: serde_json::Map<String, serde_json::Value>,
}

/// One edit to a recorded batch's item text, applied by a re-run (`from`).
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunPatchInput {
    /// Exact text to replace; `~~*~~` between a head and tail anchor spans
    /// everything between them, as in a file patch.
    pub old_string: String,
    /// The replacement text.
    pub new_string: String,
    /// Replace every occurrence in the item rather than exactly one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_all: Option<bool>,
    /// The 0-based index of the item to edit, needed when the text occurs in
    /// more than one item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<usize>,
}

/// Which machine a batch is asking for: `name` for one executor, or `os` for
/// any machine on a platform (never both), optionally refined by
/// `requiredToolchains`. Unknown keys are refused rather than ignored.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunExecutorSelectorInput {
    /// The executor's public name, exactly as `cairn://executors` lists it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The operating system the batch needs (`linux`, `macos`, `windows`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    /// Toolchains the chosen machine must advertise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_toolchains: Vec<String>,
}

/// A single run item: exactly one of `command` (shell), inline `code` (with an
/// `interpreter`), or `target` (skill script / MCP tool URI).
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunItemInput {
    /// Shell command to execute. Mutually exclusive with `code` and `target`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Short description of what this command does (5-10 words).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    /// Kill bound in milliseconds for this item, never a bound on the call.
    /// Setting it terminates this item at the bound, its result block reporting
    /// the timeout with whatever output it produced. For a shell, code, or
    /// skill-script item the bound counts from when a machine is granted the
    /// batch, not from the command's start, so preparing its cell (checkout,
    /// project setup) is charged to it; waiting in the queue for a machine is
    /// not. A batch's timeouts are one schedule from that grant: an item may
    /// use the longest timeout of each group of items that ran before it (every
    /// earlier item of a sequential batch) plus its own, never runs longer than
    /// its own timeout once started, and is reported timed out without starting
    /// if its share is spent before it can start. Omitting it lets a shell,
    /// code, or skill-script item run to completion, bounded only by the 6-hour
    /// ceiling on a single batch (a larger value is clamped to it). A response
    /// item runs to this bound, or to its definition's own timeout when it is
    /// omitted, up to the same ceiling, because its batch suspends. An MCP-tool
    /// item runs to this bound up to the same ceiling and suspends the same way;
    /// omitting it sets no kill bound below the ceiling: the item runs inline
    /// through the 120-second window and then goes to the background (see
    /// `background`). A response or MCP-tool item called from @cairn/sdk inside a
    /// shell or script item cannot suspend: with this set it ends at 120
    /// seconds, and one that goes to the background answers with its handle
    /// there. A REPL or decide item executes on the host and is capped at the
    /// 120-second synchronous window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    /// A `cairn://skills/<id>/scripts/<name>` target. Mutually exclusive with `command` and `code`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Structured args for a `target` skill script.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload: Option<RunItemPayloadInput>,
    /// Inline source to execute — the default way to run code that isn't a CLI
    /// invocation (the interpreter execs it directly; no shell, no quoting).
    /// Mutually exclusive with `command`/`target`; requires `interpreter`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Language for an inline `code` item: `typescript`/`ts` or `javascript`/`js`
    /// (both via bun), or `python`/`py` (via the bundled `uv`, with PEP 723 deps
    /// and project-env pickup), or `matlab` (via `matlab -batch`). Required iff
    /// `code` is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interpreter: Option<String>,
    /// Route this item's inline `code` into the live stateful REPL session with
    /// this slug, so variables/imports/defs persist across `run` calls. Requires
    /// `code` + `interpreter` matching the REPL's language; create the REPL
    /// first with a `write` to `cairn:~/repl/<slug>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repl: Option<String>,
    /// Whether the call waits for this item. Honoured by workflow
    /// (`cairn://workflows/...`), MCP-tool (`cairn://mcp/...`) and response
    /// (`cairn://responses/...`) targets; shell, code and skill-script items
    /// ignore it. `true` answers at once: a workflow with its URI, waking the
    /// caller when it completes; an MCP-tool or response item with its batch's
    /// `cairn:~/batches/<id>` handle, the result arriving as a notice (one such
    /// item takes its whole batch). `false` waits, suspending past the
    /// 120-second window up to `timeout` or the 6-hour ceiling. An MCP-tool item
    /// that sets neither this nor `timeout` waits through the window, then goes
    /// to the background.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    /// Suspend this turn without polling until a run batch settles, check
    /// lanes or check requests settle, a terminal exits or prints a phrase, or
    /// a duration elapses. Must be the sole item in the batch. Examples, in the
    /// order to reach for them:
    /// `{waitFor:{kind:"batch",ref:"cairn:~/batches/3"}}` (any batch handle),
    /// `{waitFor:{kind:"checks",ref:"cairn://p/CAIRN/123/1/builder/checks",on:"settled"}}`
    /// (any node's lanes, your own while a wave is in flight, or a check
    /// request),
    /// `{waitFor:{kind:"terminal",ref:"cairn:~/terminal/dev",on:"output",phrase:"ready"}}`,
    /// and `{waitFor:{duration:"3m"}}` for a state that is only about time,
    /// which ends early (`superseded_by_notice`) when anything Cairn owes you
    /// arrives: a batch, check or task result, a review, a terminal match. A
    /// checks wait whose work no machine has taken for 20 minutes resumes with
    /// `outcome:"not_placed"` and the reasons, leaving the work queued.
    #[serde(default, rename = "waitFor", skip_serializing_if = "Option::is_none")]
    pub wait_for: Option<WaitForInput>,
    /// The call-level `admission` scoped to this item, taking effect only on
    /// `command`, inline `code` and skill-script items. It combines with the
    /// call's and the other items' into one statement for the batch: the
    /// heaviest class, item floors summed in a parallel batch (the largest in
    /// a sequential one) and raised to the call's floor, and exclusive if any
    /// says so. Prefer the call-level key beside `commands`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmissionInput>,
    /// Keys an item does not define, captured to be refused by name (see
    /// [`RunInput::unknown`]).
    #[serde(flatten)]
    #[schemars(skip)]
    pub(crate) unknown: serde_json::Map<String, serde_json::Value>,
}

/// What a run call or item states about work Cairn cannot see inside it.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunAdmissionInput {
    /// The class of the hidden work: `releaseBuild`, `cargoClippy`,
    /// `cargoTest`, `cargoCheck`, `build`, `typecheck` or `vitest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    /// A memory floor: integer bytes or a size such as `"18GiB"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<RunAdmissionMemoryInput>,
    /// Hold the machine alone from admission until the batch's processes end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum RunAdmissionMemoryInput {
    Bytes(u64),
    Size(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum WaitForInput {
    Duration {
        duration: WaitDurationInput,
    },
    Terminal {
        kind: TerminalWaitKindInput,
        #[serde(rename = "ref")]
        reference: String,
        on: TerminalWaitEventInput,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phrase: Option<String>,
    },
    Checks {
        kind: ChecksWaitKindInput,
        #[serde(rename = "ref")]
        reference: String,
        on: ChecksWaitEventInput,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        suite: Option<String>,
    },
    Batch {
        kind: BatchWaitKindInput,
        #[serde(rename = "ref")]
        reference: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum BatchWaitKindInput {
    Batch,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum WaitDurationInput {
    Human(String),
    Milliseconds(u64),
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TerminalWaitKindInput {
    Terminal,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TerminalWaitEventInput {
    Exit,
    Output,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ChecksWaitKindInput {
    Checks,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ChecksWaitEventInput {
    Settled,
    Verdict,
}

/// Structured args for a `target`: positional `args` for a skill script, or a
/// named-argument `args_json` object for an MCP tool call.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunItemPayloadInput {
    /// Positional arguments appended to the script's argv (skill-script targets).
    #[serde(default)]
    args: Vec<String>,
    /// Named-argument object for an MCP tool call
    /// (`cairn://mcp/<server>/<tool>`), forwarded to the server's `tools/call`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    args_json: Option<serde_json::Value>,
    /// Keys a payload does not define, captured to be refused by name (see
    /// [`RunInput::unknown`]).
    #[serde(flatten)]
    #[schemars(skip)]
    unknown: serde_json::Map<String, serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::run_input;

    /// The advertised JSON-schema `mode` enum must list exactly the canonical
    /// `ChangeMode` variants, so the schema the model sees never drifts from the
    /// modes the shared validator accepts.
    #[test]
    fn change_input_schema_mode_enum_matches_change_mode() {
        let mut generator = schemars::SchemaGenerator::default();
        let schema = <ChangeInput as schemars::JsonSchema>::json_schema(&mut generator);
        let value = serde_json::to_value(&schema).unwrap();
        let enum_values = value["properties"]["changes"]["items"]["properties"]["mode"]["enum"]
            .as_array()
            .expect("mode enum array");
        let mut from_schema: Vec<String> = enum_values
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        from_schema.sort();
        let mut from_enum: Vec<String> = cairn_common::contract::ChangeMode::ALL
            .iter()
            .map(|m| m.as_str().to_string())
            .collect();
        from_enum.sort();
        assert_eq!(from_schema, from_enum);
    }
    /// A genuinely-absent `changes` survives the lenient deserialize + the
    /// re-serialization the validator runs on, producing the precise "not
    /// present" message rather than an opaque rmcp parse error.
    #[test]
    fn absent_changes_round_trips_to_not_present() {
        let input: ChangeInput = serde_json::from_str("{}").unwrap();
        let raw = serde_json::to_value(&input).unwrap();
        let errors = cairn_common::change_validation::validate_change_value(&raw);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].message.contains("was not present"));
    }

    /// File target without commit_msg + a bad mode + a missing target are all
    /// reported together in a single validation pass over the lenient input.
    #[test]
    fn multiple_problems_reported_in_one_pass_via_lenient_input() {
        let input: ChangeInput = serde_json::from_value(serde_json::json!({
            "changes": [
                { "target": "file:src/lib.rs", "mode": "create", "payload": { "content": "x" } },
                { "mode": "bogus" }
            ]
        }))
        .unwrap();
        let raw = serde_json::to_value(&input).unwrap();
        let errors = cairn_common::change_validation::validate_change_value(&raw);
        assert!(errors.iter().any(|e| e.field == "commit_msg"));
        assert!(errors
            .iter()
            .any(|e| e.field == "target" && e.index == Some(1)));
        assert!(errors
            .iter()
            .any(|e| e.field == "mode" && e.index == Some(1)));
    }
    #[test]
    fn run_input_parses_commands_array() {
        let input = run_input(serde_json::json!({
            "commands": [
                { "command": "npm test", "description": "tests", "timeout": 1000 },
                { "target": "cairn://skills/ui/scripts/check.sh", "payload": { "args": ["--fast"] } }
            ],
            "sequential": true,
            "stop_on_error": false,
            "commit_msg": "done"
        }));
        assert_eq!(input.commands.len(), 2);
        assert_eq!(input.sequential, Some(true));
        assert_eq!(input.stop_on_error, Some(false));
        assert_eq!(input.commit_msg.as_deref(), Some("done"));
        assert_eq!(input.commands[0].command.as_deref(), Some("npm test"));
        assert_eq!(
            input.commands[1].target.as_deref(),
            Some("cairn://skills/ui/scripts/check.sh")
        );
        assert_eq!(
            input.commands[1].payload.as_ref().unwrap().args,
            vec!["--fast".to_string()]
        );
    }

    #[test]
    fn run_input_preserves_mcp_args_json() {
        // An MCP tool call carries its named arguments in payload.args_json.
        // The field must survive deserialize so the re-serialized payload
        // forwarded to the backend still contains the args.
        let input = run_input(serde_json::json!({
            "commands": [
                { "target": "cairn://mcp/axon/look", "payload": { "args_json": { "app": "Finder" } } }
            ]
        }));
        let payload = input.commands[0].payload.as_ref().expect("payload present");
        assert_eq!(
            payload.args_json,
            Some(serde_json::json!({ "app": "Finder" }))
        );
        // Round-trip: re-serializing the input (as `run` does before forwarding)
        // keeps args_json intact.
        let reser = serde_json::to_value(&input).expect("serialize RunInput");
        assert_eq!(
            reser["commands"][0]["payload"]["args_json"],
            serde_json::json!({ "app": "Finder" })
        );
    }

    /// Both selector forms survive the forward to the backend byte for byte:
    /// the tool schema is the only place the agent's words are checked, so a
    /// key that silently changed shape here would place work elsewhere.
    #[test]
    fn run_input_forwards_each_executor_selector_form_verbatim() {
        let named = run_input(serde_json::json!({
            "commands": [{"command": "uname -m"}],
            "executor": {"name": "bglab-ub", "requiredToolchains": ["rust"]}
        }));
        assert!(validate_raw_run_input(&serde_json::to_value(&named).unwrap()).is_ok());
        assert_eq!(
            serde_json::to_value(named).expect("serialize RunInput")["executor"],
            serde_json::json!({"name": "bglab-ub", "requiredToolchains": ["rust"]})
        );

        let platform = run_input(serde_json::json!({
            "commands": [{"command": "uname -m"}],
            "executor": {"os": "linux"}
        }));
        assert!(validate_raw_run_input(&serde_json::to_value(&platform).unwrap()).is_ok());
        assert_eq!(
            serde_json::to_value(platform).expect("serialize RunInput")["executor"],
            serde_json::json!({"os": "linux"})
        );
    }

    /// The retired placement vocabulary is refused, not ignored. A silently
    /// dropped `constraints` block would run the batch wherever the fleet felt
    /// like while the caller believed it had pinned a machine.
    #[test]
    fn run_input_rejects_the_retired_placement_vocabulary() {
        for retired in [
            serde_json::json!({"executorId": "linux-builder"}),
            serde_json::json!({"deviceId": "linux-device"}),
            serde_json::json!({"arch": "x86_64"}),
        ] {
            let raw = serde_json::json!({
                "commands": [{"command": "uname -m"}],
                "executor": retired
            });
            assert!(
                serde_json::from_value::<RunInput>(raw.clone()).is_err(),
                "expected a rejection for {raw}"
            );
        }
        // A single legacy selector has one meaning and is normalized.
        let legacy = run_input(serde_json::json!({
            "commands": [{"command": "uname -m"}],
            "constraints": {"os": "linux"}
        }));
        assert!(validate_raw_run_input(&serde_json::to_value(&legacy).unwrap()).is_ok());
    }

    #[test]
    fn misplaced_executor_and_typo_keys_are_normalized_before_validation() {
        let raw = serde_json::json!({
            "commands": [{"command": "hostname", "executor": {"name": "fedora"}, "timout": 5}],
            "commitMsg": "m"
        });
        let input = run_input(raw.clone());
        assert!(validate_raw_run_input(&serde_json::to_value(&input).unwrap()).is_ok());
        let (normalized, adjustments) =
            cairn_common::run_grammar::normalize_run_input(&raw).unwrap();
        assert_eq!(
            normalized,
            serde_json::json!({
                "commands": [{"command": "hostname", "timeout": 5}],
                "executor": {"name": "fedora"}, "commit_msg": "m"
            })
        );
        assert_eq!(adjustments.len(), 3);
    }

    #[test]
    fn unmappable_keys_are_refused_by_location() {
        let input = run_input(serde_json::json!({
            "commands": [{"command": "true", "timout": 5, "zzqq": true}],
            "commitMsg": "m"
        }));
        let error = validate_raw_run_input(&serde_json::to_value(&input).unwrap())
            .expect_err("unmappable key is refused");
        assert!(error.contains("commands[0].zzqq"), "{error}");
        assert!(error.ends_with("Nothing ran."), "{error}");
    }

    /// `background` is a documented key (workflow, MCP-tool and response
    /// targets): it reaches the backend instead of being dropped.
    #[test]
    fn background_is_forwarded() {
        let input = run_input(serde_json::json!({
            "commands": [{"target": "cairn://workflows/w", "background": true}]
        }));
        assert!(validate_raw_run_input(&serde_json::to_value(&input).unwrap()).is_ok());
        assert_eq!(
            serde_json::to_value(&input).expect("serialize RunInput")["commands"][0]["background"],
            serde_json::json!(true)
        );
    }

    /// The capture of unknown keys stays out of the schema the model reads.
    #[test]
    fn the_published_run_schema_does_not_advertise_the_capture() {
        let schema = serde_json::to_string(&schemars::schema_for!(RunInput))
            .expect("the run tool schema serializes");
        assert!(!schema.contains("\"unknown\""), "{schema}");
        assert!(schema.contains("\"background\""), "{schema}");
    }

    /// The retired key is refused, not advertised. Publishing it in the tool
    /// schema would invite the very call the validator exists to reject.
    #[test]
    fn the_published_run_schema_does_not_advertise_the_retired_key() {
        let schema = serde_json::to_value(schemars::schema_for!(RunInput))
            .expect("the run tool schema serializes");
        let properties = schema
            .pointer("/properties")
            .and_then(serde_json::Value::as_object)
            .expect("RunInput publishes properties");
        assert!(
            properties.contains_key("executor"),
            "the placement key must be discoverable: {properties:?}"
        );
        assert!(
            !properties.contains_key("constraints"),
            "the retired placement key must not be advertised: {properties:?}"
        );
    }

    /// The preflight has no fleet: it reads a string selector provisionally to
    /// validate the call, but forwards the agent's string untouched for the
    /// host to confirm. Only a string that can name nothing is refused here.
    #[test]
    fn the_preflight_accepts_a_string_selector_and_forwards_it_as_written() {
        for shorthand in ["linux", " MacOS ", "bginf-studio", "not-yet-known"] {
            let raw = serde_json::json!({
                "commands": [{"command": "true"}],
                "executor": shorthand
            });
            assert!(validate_raw_run_input(&raw).is_ok(), "{shorthand:?}");
            assert_eq!(raw["executor"], shorthand, "the raw call is not rewritten");
        }
        let in_items = serde_json::json!({"commands": [
            {"command": "a", "executor": "fedora"},
            {"command": "b", "executor": {"name": "fedora"}}
        ]});
        assert!(validate_raw_run_input(&in_items).is_ok());
        for nothing in ["", "  ", "---"] {
            let raw = serde_json::json!({
                "commands": [{"command": "true"}],
                "executor": nothing
            });
            let refusal = validate_raw_run_input(&raw).unwrap_err();
            assert!(refusal.contains("`executor`"), "{refusal}");
        }
    }

    /// `admission` is published beside `commands`, with the keys a statement
    /// takes, and a call carrying it validates over several items.
    #[test]
    fn the_published_run_schema_offers_a_call_level_admission() {
        let schema = serde_json::to_value(schemars::schema_for!(RunInput)).unwrap();
        let reference = schema
            .pointer("/properties/admission")
            .map(ToString::to_string)
            .expect("admission is published beside commands");
        assert!(reference.contains("RunAdmissionInput"), "{reference}");
        let definition = schema
            .pointer("/$defs/RunAdmissionInput/properties")
            .and_then(serde_json::Value::as_object)
            .expect("the admission definition is published");
        for key in ["class", "memory", "exclusive"] {
            assert!(definition.contains_key(key), "{key}: {definition:?}");
        }
        let call = serde_json::json!({
            "commands": [{"command": "true"}, {"code": "print(1)", "interpreter": "python"}],
            "admission": {"memory": "19GiB", "exclusive": true}
        });
        let input = run_input(call.clone());
        assert_eq!(serde_json::to_value(&input).unwrap(), call);
        assert!(validate_raw_run_input(&call).is_ok());
    }

    /// An empty selector and a self-contradicting one are caller errors.
    #[test]
    fn run_input_rejects_empty_and_contradictory_executor_selectors() {
        let empty =
            run_input(serde_json::json!({"commands": [{"command": "true"}], "executor": {}}));
        assert!(
            validate_raw_run_input(&serde_json::to_value(&empty).unwrap())
                .unwrap_err()
                .contains("at least one")
        );
        let both = run_input(serde_json::json!({
            "commands": [{"command": "true"}],
            "executor": {"name": "bglab-ub", "os": "linux"}
        }));
        assert!(
            validate_raw_run_input(&serde_json::to_value(&both).unwrap())
                .unwrap_err()
                .contains("never both")
        );
    }

    #[test]
    fn validate_run_input_accepts_each_wait_form_and_rejects_mixtures() {
        for wait_for in [
            serde_json::json!({"duration":"3m"}),
            serde_json::json!({"duration":25}),
            serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/tests","on":"exit"}),
            serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/dev","on":"output","phrase":"ready"}),
            serde_json::json!({"kind":"checks","ref":"cairn:~/checks","on":"settled"}),
            serde_json::json!({"kind":"batch","ref":"cairn:~/batches/3"}),
        ] {
            let input = run_input(serde_json::json!({"commands":[{"waitFor":wait_for}]}));
            assert!(validate_raw_run_input(&serde_json::to_value(&input).unwrap()).is_ok());
        }
        let mixed = run_input(
            serde_json::json!({"commands":[{"waitFor":{"duration":"3m"}},{"command":"echo no"}]}),
        );
        assert!(
            validate_raw_run_input(&serde_json::to_value(&mixed).unwrap())
                .unwrap_err()
                .contains("only item")
        );
        let branch = run_input(
            serde_json::json!({"commands":[{"waitFor":{"duration":"3m"}}],"branch":"main"}),
        );
        assert!(
            validate_raw_run_input(&serde_json::to_value(&branch).unwrap())
                .unwrap_err()
                .contains("branch")
        );
        let commit = run_input(
            serde_json::json!({"commands":[{"waitFor":{"duration":"3m"}}],"commit_msg":"no"}),
        );
        assert!(
            validate_raw_run_input(&serde_json::to_value(&commit).unwrap())
                .unwrap_err()
                .contains("commit_msg")
        );
    }

    /// `from` replaces `commands`: exactly one of the two, and `patch` and a
    /// call-level `timeout` only beside `from`.
    #[test]
    fn javascript_shapes_preserve_the_ordinary_forms() {
        use serde_json::json;

        let read = serde_json::from_value::<ReadFileInput>(json!({
            "js": "return 1;",
            "toolSummary": "Compute a value"
        }))
        .unwrap();
        assert_eq!(read.js.as_deref(), Some("return 1;"));
        assert!(read.paths.is_none());
        assert!(serde_json::from_value::<ReadFileInput>(json!({
            "js": "return 1;",
            "paths": []
        }))
        .is_err());
        assert!(serde_json::from_value::<ReadFileInput>(json!({"js": " "})).is_err());
        assert!(serde_json::from_value::<ReadFileInput>(json!({"paths": ["file:x"]})).is_ok());

        assert!(validate_raw_run_input(&json!({"js": "return 1;"})).is_ok());
        for key in ["from", "commands", "branch", "timeout", "commit_msg"] {
            let mut payload = json!({"js": "return 1;"});
            payload[key] = serde_json::Value::Null;
            assert!(validate_raw_run_input(&payload).is_err(), "{key}");
        }
        assert!(validate_raw_run_input(&json!({"js": " "})).is_err());
        assert!(validate_raw_run_input(&json!({
            "commands": [{"code": "console.log(1)", "interpreter": "typescript"}]
        }))
        .is_ok());
    }

    #[test]
    fn a_rerun_names_from_instead_of_commands() {
        let valid = |raw: serde_json::Value| validate_raw_run_input(&raw);
        assert!(valid(serde_json::json!({"from": "cairn:~/batches/5"})).is_ok());
        assert!(valid(serde_json::json!({
            "from": "cairn:~/batches/5",
            "patch": [{"old_string": "rows[0]", "new_string": "rows[1]", "item": 0}],
            "timeout": 9000,
            "executor": {"name": "bbs"},
            "branch": "main"
        }))
        .is_ok());
        assert!(valid(serde_json::json!({
            "from": "cairn:~/batches/5",
            "commands": [{"command": "true"}]
        }))
        .unwrap_err()
        .contains("never both"));
        assert!(valid(serde_json::json!({
            "from": "cairn:~/batches/5",
            "patch": [{"old_string": "", "new_string": "x"}]
        }))
        .is_err());
        assert!(
            valid(serde_json::json!({"commands": [{"command": "true"}], "patch": []})).is_err(),
            "`patch` names an edit to a recorded batch, so it is refused beside `commands`"
        );
        assert!(valid(serde_json::json!({})).unwrap_err().contains("from"));
    }

    #[test]
    fn the_published_run_schema_requires_neither_commands_nor_from() {
        let schema = serde_json::to_value(schemars::schema_for!(RunInput)).unwrap();
        let required = schema
            .get("required")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default();
        assert!(
            !required.contains(&serde_json::json!("commands")),
            "{required:?}"
        );
        let properties = schema["properties"].as_object().unwrap();
        for key in ["from", "patch", "timeout"] {
            assert!(properties.contains_key(key), "{key} is published");
        }
    }

    #[test]
    fn validate_run_input_rejects_empty_commands() {
        let input = run_input(serde_json::json!({ "commands": [] }));
        assert!(validate_raw_run_input(&serde_json::to_value(&input).unwrap()).is_err());
    }

    #[test]
    fn validate_run_input_rejects_item_with_both_command_and_target() {
        let input = run_input(serde_json::json!({
            "commands": [{ "command": "echo hi", "target": "cairn://skills/ui/scripts/x.sh" }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(err.contains("both"));
    }

    #[test]
    fn validate_run_input_rejects_item_with_none_of_the_three_kinds() {
        let input = run_input(serde_json::json!({
            "commands": [{ "description": "nothing" }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(err.contains("none of"), "got: {err}");
    }

    #[test]
    fn validate_run_input_accepts_well_formed_batch() {
        let input = run_input(serde_json::json!({
            "commands": [
                { "command": "echo a" },
                { "target": "cairn://skills/ui/scripts/x.sh" }
            ]
        }));
        assert!(validate_raw_run_input(&serde_json::to_value(&input).unwrap()).is_ok());
    }

    #[test]
    fn validate_run_input_accepts_code_item_with_interpreter() {
        let input = run_input(serde_json::json!({
            "commands": [{ "code": "console.log(1)", "interpreter": "typescript" }]
        }));
        assert!(validate_raw_run_input(&serde_json::to_value(&input).unwrap()).is_ok());
        assert_eq!(input.commands[0].code.as_deref(), Some("console.log(1)"));
        assert_eq!(input.commands[0].interpreter.as_deref(), Some("typescript"));
    }

    #[test]
    fn validate_run_input_rejects_code_with_command() {
        let input = run_input(serde_json::json!({
            "commands": [{ "code": "print(1)", "interpreter": "python", "command": "echo hi" }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(err.contains("both") && err.contains("code"), "got: {err}");
    }

    #[test]
    fn validate_run_input_rejects_code_with_target() {
        let input = run_input(serde_json::json!({
            "commands": [{ "code": "print(1)", "interpreter": "python", "target": "cairn://skills/ui/scripts/x.sh" }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(err.contains("both"), "got: {err}");
    }

    #[test]
    fn validate_run_input_rejects_code_without_interpreter() {
        let input = run_input(serde_json::json!({
            "commands": [{ "code": "print(1)" }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(err.contains("interpreter"), "got: {err}");
    }

    #[test]
    fn validate_run_input_rejects_interpreter_without_code() {
        let input = run_input(serde_json::json!({
            "commands": [{ "command": "echo hi", "interpreter": "python" }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(
            err.contains("interpreter") && err.contains("code"),
            "got: {err}"
        );
    }

    #[test]
    fn validate_run_input_rejects_code_with_payload() {
        let input = run_input(serde_json::json!({
            "commands": [{ "code": "print(1)", "interpreter": "python", "payload": { "args": ["x"] } }]
        }));
        let err = validate_raw_run_input(&serde_json::to_value(&input).unwrap()).unwrap_err();
        assert!(
            err.contains("payload") && err.contains("code"),
            "got: {err}"
        );
    }
}
