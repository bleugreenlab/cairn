use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeItemInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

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
                                "description": "This item's keys, for file and resource targets alike. The tool description lists each file mode's keys. revert takes exactly {commit}, the full immutable commit object ID; it requires bare file:, must be the sole change, always creates a new child commit, and does not support preview or atomic:false. For a resource, read the target URI for its exact keys.",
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

// WHY: each raw input reaches the host as the model sent it, so a call the host refuses is
// still recorded and can be patched; the published schema stays fully typed.
fn replayable(schema: schemars::Schema, items: &str) -> schemars::Schema {
    let mut schema = schema.to_value();
    if let Some(fields) = schema.as_object_mut() {
        fields.remove("required");
    }
    if let Some(properties) = schema
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
    {
        properties.insert("from".into(), serde_json::json!({
            "type": "string",
            "description": format!("Instead of `{items}`: send a recorded call again, by its address (`cairn:~/calls/12`, or another node's). Other options replace the recorded ones.")
        }));
        properties.insert("patch".into(), serde_json::json!({
            "type": "array",
            "description": "With `from`: ordered edits to what it sends. `old_string` matches in one string, or is one whole key name (`body`).",
            "items": {
                "type": "object",
                "required": ["old_string", "new_string"],
                "properties": {
                    "old_string": {"type": "string"},
                    "new_string": {"type": "string"},
                    "replace_all": {"type": "boolean"},
                    "item": {"type": "integer", "minimum": 0}
                }
            }
        }));
        properties.insert(
            "drop".into(),
            serde_json::json!({
                "type": "array",
                "items": {"type": "integer", "minimum": 0},
                "description": "With `from`: items to leave out, numbered from 0."
            }),
        );
        properties.insert(
            "only".into(),
            serde_json::json!({
                "anyOf": [
                    {"enum": ["failed", "all"]},
                    {"type": "array", "items": {"type": "integer", "minimum": 0}}
                ],
                "description": "With `from`: which items to send."
            }),
        );
    }
    schema.try_into().expect("an object is a schema")
}

#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
pub struct RawChangeInput(pub serde_json::Value);

impl schemars::JsonSchema for RawChangeInput {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "RawChangeInput".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        replayable(ChangeInput::json_schema(generator), "changes")
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
pub struct RawReadInput(pub serde_json::Value);

impl schemars::JsonSchema for RawReadInput {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "RawReadInput".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        replayable(ReadFileInput::json_schema(generator), "paths")
    }
}

/// Input for the always-array read tool.
///
/// `paths` is a non-empty list of self-contained target URIs. All per-target
/// scoping (`offset`, `limit`, `grep`, `issue_history`, `branch`) rides in each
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

impl ReadFileInput {
    pub fn for_paths(paths: Vec<String>) -> Self {
        Self {
            paths: Some(paths),
            js: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
pub struct RawSearchInput(pub serde_json::Value);

impl schemars::JsonSchema for RawSearchInput {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "RawSearchInput".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        replayable(SearchInput::json_schema(generator), "items")
    }
}

#[derive(schemars::JsonSchema)]
#[allow(dead_code)]
struct SearchInput {
    /// What to look for, each item one search. They run together and answer in order.
    items: Vec<SearchItemInput>,
}

#[derive(schemars::JsonSchema)]
#[allow(dead_code)]
struct SearchItemInput {
    /// Words, ranked: the best matches.
    query: Option<String>,
    /// A regex over file contents: every match.
    pattern: Option<String>,
    /// An ast-grep pattern over code: every match.
    ast: Option<String>,
    /// `project` (default), `here`, `workspace`, `web`, `files`, or a project, issue or thread address.
    scope: Option<String>,
    /// A directory or file to search, relative to the project root.
    path: Option<String>,
    /// Selects files by name. Alone, lists every file it matches.
    glob: Option<String>,
    /// The branch, commit or node to search instead of your own commit.
    revision: Option<String>,
    /// With `pattern`: a file type such as `rust` or `ts`.
    file_type: Option<String>,
    ignore_case: Option<bool>,
    /// Lines of context after each match.
    after: Option<u32>,
    before: Option<u32>,
    /// Lines of context on both sides.
    context: Option<u32>,
    /// `files_with_matches` (default), `content` or `count`.
    output_mode: Option<String>,
    /// The most results to show: by default 30 matches, 50 files, or 20 ranked hits. Counts always cover every match.
    limit: Option<u32>,
    offset: Option<u32>,
    /// Show only the matched text.
    only_matching: Option<bool>,
    multiline: Option<bool>,
    /// A regex for lines to drop from the matches.
    exclude: Option<String>,
    /// With `query`: result kinds, comma-separated, such as `issue,post,file`.
    kind: Option<String>,
    /// With `query`: from this local day or RFC 3339 time.
    since: Option<String>,
    until: Option<String>,
    issue: Option<String>,
    thread: Option<String>,
    role: Option<String>,
    /// With `query`: `operator` for words the operator wrote.
    authored: Option<String>,
    /// With `query`: match titles only.
    title_only: Option<bool>,
    /// With `query`: also match by meaning.
    semantic: Option<bool>,
    /// With `query`: never offer web results.
    local: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
pub struct RawRunInput(pub serde_json::Value);

impl schemars::JsonSchema for RawRunInput {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "RawRunInput".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // WHY: MCP requires the input schema's root to be the object itself, not a $ref to a definition.
        replayable(RunInput::json_schema(generator), "commands")
    }
}

/// Input for run tool: an ordered batch of invocations.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunInput {
    /// Instead of commands: an async JavaScript or TypeScript body.
    /// Apply command options to a nested cairn.run call, not here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js: Option<String>,
    /// Ordered invocations, each exactly one of a shell `command`, inline `code` with an
    /// `interpreter`, or a `target`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<RunItemInput>,
    /// Only with `from`: the timeout (ms) every re-run item gets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    /// Run items in input order instead of concurrently (default: false = parallel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequential: Option<bool>,
    /// In sequential mode, abort remaining items after a failure (default: true).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_on_error: Option<bool>,
    /// Commits the tracked changes a batch leaves, once, when it settles:
    /// a failed item does not prevent the commit. "^" commits with the previous
    /// commit's description; on an agent branch this always creates a new commit
    /// and never rewrites the previous one. Without it a managed batch's changes
    /// are discarded. Cannot be combined with `branch`.
    #[serde(
        rename = "commit_msg",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub commit_msg: Option<String>,
    /// Run the batch against another revision (a branch name, a commit, or a node URI).
    /// Verdict-only: its tracked writes are discarded, and commit_msg, MCP, and REPL items
    /// are rejected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Where this batch runs. Omit it by default; state it for a platform, toolchain or
    /// host the work genuinely needs. It overrides the node default for this call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<RunExecutorSelectorInput>,
    /// Standing grants this batch cites by label (`["sgpd-rig"]`): a host
    /// login or a signed-in tool your project holds, listed at `cairn://grants?view=reach`.
    /// The batch runs on the grant's machine with that reach added to your own
    /// fence, with no card. A label your project does not hold, a revoked one,
    /// or an `executor` naming another machine is refused, naming why.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<String>,
    /// What Cairn cannot see inside inline code or a script, stated once for the whole
    /// batch. Applies only when it has a `command`, inline `code` or skill-script item.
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

/// Which machine a batch is asking for: `os` for any machine on a platform,
/// optionally refined by `requiredToolchains`, or `name` for one executor
/// (never both `os` and `name`). Unknown keys are refused rather than ignored.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunExecutorSelectorInput {
    /// One executor's public name, for host-specific debugging or choosing a
    /// machine-service MCP host; omit it for ordinary work.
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
    /// Chat charts the first one or two reported metric keys when omitted.
    /// Set `[]` to hide chat charts or, for example, `["loss", "rate"]` to
    /// choose keys in order. All reported metrics remain chartable in Output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_metrics: Option<Vec<String>>,
    /// Shell command to execute. Mutually exclusive with `code` and `target`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Short description of what this command does (5-10 words).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    /// Kill bound in milliseconds for this item, never a bound on the call: it ends there
    /// and reports what it produced. For a shell, code, or skill-script item the bound
    /// counts from when a machine is granted the batch, so preparing its cell (checkout,
    /// project setup) is charged to it and waiting in the queue is not. A batch's timeouts
    /// are one schedule from that grant: an item may use the longest timeout of each group
    /// of items that ran before it (every earlier item of a sequential batch) plus its own,
    /// never runs longer than its own once started, and is reported timed out without
    /// starting if its share is spent first. Omit it to let the item run to completion
    /// under the 6-hour ceiling, which also clamps a larger value. A REPL or decide item is
    /// capped at the 120-second window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    /// A `cairn://skills/<id>/scripts/<name>` target. Mutually exclusive with `command` and `code`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Structured args for a `target` skill script.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload: Option<RunItemPayloadInput>,
    /// Inline source to execute. Requires `interpreter`; excludes `command` and `target`.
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
    /// Whether the call waits for this workflow, MCP-tool or response item; other items
    /// ignore it. `true` answers at once, with a workflow's URI (it wakes you when it
    /// completes) or the batch's handle (its result arrives as a notice). `false` waits as
    /// a declared `timeout` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    /// Suspend this turn until a run batch or checks settle, a terminal exits or prints a
    /// phrase, or a duration elapses. The only item in its batch. A checks wait whose work
    /// no machine has taken for 20 minutes resumes with `outcome:"not_placed"` and the
    /// reasons, leaving the work queued.
    #[serde(default, rename = "waitFor", skip_serializing_if = "Option::is_none")]
    pub wait_for: Option<WaitForInput>,
    /// The call-level `admission` for this item alone (`command`, inline `code` and skill
    /// scripts). Items combine: the heaviest class, floors summed in a parallel batch (the
    /// largest in a sequential one), and exclusive if any says so. Prefer the call-level
    /// key.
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
    #[test]
    fn absent_changes_round_trips_to_not_present() {
        let input: ChangeInput = serde_json::from_str("{}").unwrap();
        let raw = serde_json::to_value(&input).unwrap();
        let errors = cairn_common::change_validation::validate_change_value(&raw);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].message.contains("was not present"));
    }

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
        let reser = serde_json::to_value(&input).expect("serialize RunInput");
        assert_eq!(
            reser["commands"][0]["payload"]["args_json"],
            serde_json::json!({ "app": "Finder" })
        );
    }

    #[test]
    fn run_input_forwards_each_executor_selector_form_verbatim() {
        let named = run_input(serde_json::json!({
            "commands": [{"command": "uname -m"}],
            "executor": {"name": "bglab-ub", "requiredToolchains": ["rust"]}
        }));
        assert_eq!(
            serde_json::to_value(named).expect("serialize RunInput")["executor"],
            serde_json::json!({"name": "bglab-ub", "requiredToolchains": ["rust"]})
        );

        let platform = run_input(serde_json::json!({
            "commands": [{"command": "uname -m"}],
            "executor": {"os": "linux"}
        }));
        assert_eq!(
            serde_json::to_value(platform).expect("serialize RunInput")["executor"],
            serde_json::json!({"os": "linux"})
        );
    }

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
    }

    #[test]
    fn misplaced_executor_and_typo_keys_are_normalized_before_validation() {
        let raw = serde_json::json!({
            "commands": [{"command": "hostname", "executor": {"name": "fedora"}, "timout": 5}],
            "commitMsg": "m"
        });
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
    fn background_is_forwarded() {
        let input = run_input(serde_json::json!({
            "commands": [{"target": "cairn://workflows/w", "background": true}]
        }));
        assert_eq!(
            serde_json::to_value(&input).expect("serialize RunInput")["commands"][0]["background"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn the_published_run_schema_does_not_advertise_the_capture() {
        let schema = serde_json::to_string(&schemars::schema_for!(RunInput))
            .expect("the run tool schema serializes");
        assert!(!schema.contains("\"unknown\""), "{schema}");
        assert!(schema.contains("\"background\""), "{schema}");
    }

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
    }

    #[test]
    fn every_verb_publishes_one_typed_replay_shape_and_requires_neither_form() {
        fn published<T: schemars::JsonSchema>() -> serde_json::Value {
            serde_json::to_value(schemars::schema_for!(T)).unwrap()
        }
        for (schema, items) in [
            (published::<RawReadInput>(), "paths"),
            (published::<RawSearchInput>(), "items"),
            (published::<RawChangeInput>(), "changes"),
            (published::<RawRunInput>(), "commands"),
        ] {
            assert!(schema.get("required").is_none(), "{items}");
            let properties = schema["properties"].as_object().unwrap();
            assert!(properties[items].to_string().contains("array"), "{items}");
            assert_eq!(properties["from"]["type"], "string");
            assert_eq!(
                properties["patch"]["items"]["required"],
                serde_json::json!(["old_string", "new_string"])
            );
            assert_eq!(properties["drop"]["items"]["type"], "integer");
            assert_eq!(
                properties["only"]["anyOf"][0]["enum"],
                serde_json::json!(["failed", "all"])
            );
        }
    }
}
