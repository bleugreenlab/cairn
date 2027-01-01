use serde::{Deserialize, Serialize};

fn change_schema() -> schemars::Schema {
    serde_json::from_value::<schemars::Schema>(serde_json::json!({
            "type": "object",
            "properties": {
                "changes": {
                    "description": "Mutations, applied in order.",
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["target", "mode"],
                        "properties": {
                            "target": {
                                "type": "string",
                                "description": "A `file:` or `cairn:` URI."
                            },
                            "mode": {
                                "type": "string",
                                "enum": ["create", "append", "patch", "unified_patch", "replace", "delete", "rename", "apply", "revert"],
                                "description": "What to do to the target. `apply` takes only the `apply_uri` of a pending preview. An unsupported target/mode pair fails explicitly."
                            },
                            "payload": {
                                "type": "object",
                                "description": "This item's keys, for file and resource targets alike.",
                                "additionalProperties": true
                            }
                        }
                    }
                },
                "commit_msg": {
                    "type": "string",
                    "description": "Message of the one commit this call's file edits make. Omit it and Cairn writes one from the targets and says so. \"^\" commits with the previous commit's description; on an agent branch this always creates a new commit and never rewrites the previous one. Resource-only calls need none."
                },
                "preview": {
                    "type": "boolean",
                    "description": "Validate and report without side effects. Land it by sending one item whose target is the returned `apply_uri`, with `mode:\"apply\"`."
                },
                "atomic": {
                    "type": "boolean",
                    "description": "Default false: every item that matches applies, failures are reported per item, and only files that applied are committed. true stops at the first failure and commits no file edit; resource writes already made stay."
                },
                "conflict_markers_reason": {
                    "type": "string",
                    "description": "Why this commit deliberately contains literal Git conflict markers (a documentation example or test fixture); without it such a commit is REFUSED. Recorded with the commit."
                }
            }
        }))
        .unwrap()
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

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        replayable(change_schema(), "changes")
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

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ReadFileInput {
    /// Target URIs, read in order, each with its own `?key=value&...` scoping; there is no call-level `offset` or `limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paths: Option<Vec<String>>,
    /// Instead of paths: an async JavaScript or TypeScript body.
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
    /// Words, ranked: the best matches. `"two words"` in double quotes must appear exactly so.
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
    /// With `query`: `relevance` (default), or `oldest` or `newest` for the first or latest mention.
    order: Option<String>,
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

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunInput {
    /// Instead of commands: an async JavaScript or TypeScript body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js: Option<String>,
    /// Each exactly one of `command`, `code` with `interpreter`, `target`, or `waitFor`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<RunItemInput>,
    /// With `from`: every item's timeout.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "cairn_common::duration::deserialize_timeout"
    )]
    #[schemars(with = "Option<WaitDurationInput>")]
    pub timeout: Option<u32>,
    /// Default false: items run in parallel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequential: Option<bool>,
    /// With `sequential`. Default true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_on_error: Option<bool>,
    /// Commits the batch's tracked changes.
    #[serde(
        rename = "commit_msg",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub commit_msg: Option<String>,
    /// Another revision to run against, verdict-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Omit by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<RunExecutorSelectorInput>,
    /// Labels of standing grants your project holds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<String>,
    /// Read-only thread-bucket folders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<Vec<RunBucketProjectionInput>>,
    /// Heavy work hidden inside inline code or a script.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmissionInput>,
    /// Why this commit deliberately contains literal Git conflict markers.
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

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunBucketProjectionInput {
    /// Thread bucket or folder URI.
    pub uri: String,
    /// One path component.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#as: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunExecutorSelectorInput {
    /// One machine. Never with `os` or `arch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// `linux`, `macos` or `windows`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    /// `x86_64` or `aarch64`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_toolchains: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunItemInput {
    /// Metric keys to chart in chat, in order. Omitted, the first one or two; `[]`, none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_metrics: Option<Vec<String>>,
    /// A shell command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// What this command does, in 5-10 words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    /// Kills this item: `"15m"`, `"90s"` or milliseconds.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "cairn_common::duration::deserialize_timeout"
    )]
    #[schemars(with = "Option<WaitDurationInput>")]
    pub timeout: Option<u32>,
    /// The `cairn:` address of a skill script, tool or other runnable resource.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload: Option<RunItemPayloadInput>,
    /// Source for `interpreter`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// `typescript` (`ts`), `javascript` (`js`), `python` (`py`) or `matlab`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interpreter: Option<String>,
    /// Slug of a session at `cairn:~/repl/<slug>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repl: Option<String>,
    /// MCP-tool, response and workflow items: `true` answers at once, `false` waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    /// The only item in its batch.
    #[serde(default, rename = "waitFor", skip_serializing_if = "Option::is_none")]
    pub wait_for: Option<WaitForInput>,
    /// For this item alone. Prefer the call-level key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmissionInput>,
    /// Keys an item does not define, captured to be refused by name (see
    /// [`RunInput::unknown`]).
    #[serde(flatten)]
    #[schemars(skip)]
    pub(crate) unknown: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunAdmissionInput {
    /// `releaseBuild`, `cargoClippy`, `cargoTest`, `cargoCheck`, `build`, `typecheck` or `vitest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    /// A floor: bytes or `"18GiB"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<RunAdmissionMemoryInput>,
    /// Hold the machine alone.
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

#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunItemPayloadInput {
    /// Positional arguments for a skill script.
    #[serde(default)]
    args: Vec<String>,
    /// Named arguments for every other target.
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
    #[test]
    fn run_schema_and_typed_input_accept_duration_strings() {
        let schema = serde_json::to_string(&schemars::schema_for!(super::RawRunInput)).unwrap();
        assert!(schema.contains("WaitDurationInput"));
        for (duration, millis) in [("15m", 900_000), ("90s", 90_000), ("900ms", 900)] {
            let input: super::RunInput = serde_json::from_value(serde_json::json!({
                "commands":[{"command":"true","timeout":duration}], "timeout":duration
            }))
            .unwrap();
            assert_eq!(input.timeout, Some(millis));
            assert_eq!(input.commands[0].timeout, Some(millis));
        }
        for timeout in [
            serde_json::json!("90"),
            serde_json::json!(0.5),
            serde_json::json!([]),
            serde_json::json!("50d"),
        ] {
            assert!(serde_json::from_value::<super::RunInput>(
                serde_json::json!({"timeout":timeout})
            )
            .is_err());
        }
    }

    use super::*;
    use crate::test_support::run_input;

    #[test]
    fn change_input_schema_mode_enum_matches_change_mode() {
        let value = change_schema().to_value();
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
            "executor": {"os": "linux", "arch": "x86_64"}
        }));
        assert_eq!(
            serde_json::to_value(platform).expect("serialize RunInput")["executor"],
            serde_json::json!({"os": "linux", "arch": "x86_64"})
        );
    }

    #[test]
    fn run_input_rejects_the_retired_placement_vocabulary() {
        for retired in [
            serde_json::json!({"executorId": "linux-builder"}),
            serde_json::json!({"deviceId": "linux-device"}),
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
