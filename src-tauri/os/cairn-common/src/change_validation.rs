//! Single-pass, pure validation for the canonical `write` (change) carrier.
//!
//! This is the one place that decides whether a `write` payload is well-formed,
//! shared by every call site so the error text is identical everywhere:
//!
//! - `cairn-cmd`'s `write()` runs it pre-flight on the raw arguments, so the
//!   model gets every problem in one response with no server round-trip. The
//!   rmcp-facing input type is deliberately lenient (all fields optional) so
//!   serde never hard-rejects with an opaque `-32602 missing field 'changes'`;
//!   this validator owns the message instead.
//! - `cairn-core`'s `handle_write` runs the same function as the authoritative
//!   gate before the strict typed deserialize, so external MCP clients and the
//!   headless server are held to the same contract.
//!
//! It operates on the raw `serde_json::Value` (not a typed struct) so it can run
//! before any rewrite/expansion and report the *actual* JSON shape it found.
//! Crucially, it collects **all** blocking problems and returns them together
//! rather than stopping at the first — the model should learn every requirement
//! in a single pass.

use crate::adjustment::Adjustment;
use crate::contract::ChangeMode;
use serde_json::Value;

/// Coarse classification of a change target, used by validation and (via
/// `cairn-core`'s `target_family`) by the dispatcher. A strict superset of the
/// dispatcher's rule: it accepts both `cairn://` and `cairn:~` as resources so
/// it is correct on raw, pre-rewrite input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetKind {
    File,
    Resource,
    Invalid,
}

/// Classify a change target by its URI scheme.
///
/// - `file:...` -> File (worktree-relative, absolute, or bare `file:` root)
/// - `cairn:...` -> Resource (covers canonical `cairn://` and home-relative `cairn:~`)
/// - anything else -> Invalid
pub fn classify_target(target: &str) -> TargetKind {
    if target.starts_with("file:") {
        TargetKind::File
    } else if target.starts_with("cairn:") {
        TargetKind::Resource
    } else {
        TargetKind::Invalid
    }
}

/// One blocking problem with a `write` payload. `index` is the offending
/// `changes[]` position when the problem is item-scoped, or `None` for a
/// whole-call problem (e.g. `changes` absent).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeValidationError {
    pub index: Option<usize>,
    pub field: &'static str,
    pub message: String,
}

/// Human-readable name for a JSON value's type, for shape-mismatch messages.
fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Comma-separated list of every accepted mode, for invalid-mode messages.
fn allowed_modes() -> String {
    ChangeMode::ALL
        .iter()
        .map(|mode| mode.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Parse a mode string against the canonical `ChangeMode` enum (lowercase).
fn parse_mode(raw: &str) -> Option<ChangeMode> {
    serde_json::from_value::<ChangeMode>(Value::String(raw.to_string())).ok()
}

const COMMIT_MSG_GUIDANCE: &str =
    "file-target changes require a commit_msg so the work is committed to git — \
     uncommitted worktree edits are lost permanently if the worktree is cleaned up. \
     Pass a descriptive commit_msg (or \"^\" to commit with the previous commit's description; on an agent branch this always creates a new commit and never rewrites the previous commit in place).";

/// Mode spellings the enum does not define, each with the one mode it means.
const MODE_SYNONYMS: &[(&str, ChangeMode)] = &[
    ("update", ChangeMode::Patch),
    ("add", ChangeMode::Append),
    ("insert", ChangeMode::Append),
    ("remove", ChangeMode::Delete),
];

/// The kinds a thread's starter `journal` row takes; the table's CHECK.
const JOURNAL_KINDS: &[&str] = &[
    "event",
    "decision",
    "lesson",
    "practice",
    "reference",
    "watch",
    "question",
    "queue",
];

const MODE_MAPPED: &str = "the one mode that spelling means";
const JOURNAL_KIND_MODE: &str =
    "a journal kind names the row to append, not a mode, so it is the row's `kind`";
const COMMIT_MSG_DERIVED: &str = "file edits are always committed, so the message was written from the targets; pass commit_msg to word it yourself";

fn is_journal_collection(target: &str) -> bool {
    let path = target.split('?').next().unwrap_or(target);
    path.trim_end_matches('/').ends_with("/db/journal")
}

/// Bring a raw `write` payload to the shape [`validate_change_value`] accepts
/// wherever an item can mean exactly one thing, and return what was changed,
/// each keyed to its `changes[]` index. Run before validation by every caller
/// that validates, so the pre-flight and the host agree.
///
/// - A mode synonym (`update`, `add`, `insert`, `remove`) or a mode in another
///   case becomes the mode it means.
/// - On a thread's `.../db/journal` collection, a journal kind used as the
///   mode (`decision`, `watch`, ...) becomes `append` with `kind` set, unless
///   the payload already names a different kind.
/// - A write with file targets and no `commit_msg` gets one derived from its
///   targets ([`derived_commit_message`]), keyed to its first file item. A
///   preview-shaped call writes nothing and gets none.
pub fn normalize_change_value(payload: &mut Value) -> Vec<(usize, Adjustment)> {
    let mut adjustments = Vec::new();
    let Some(obj) = payload.as_object_mut() else {
        return adjustments;
    };
    let Some(Value::Array(items)) = obj.get_mut("changes") else {
        return adjustments;
    };
    for (index, item) in items.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        let Some(Value::String(raw)) = item.get("mode").cloned() else {
            continue;
        };
        if parse_mode(&raw).is_some() {
            continue;
        }
        let lowered = raw.trim().to_ascii_lowercase();
        let target = item.get("target").and_then(Value::as_str).unwrap_or("");
        let mapped = parse_mode(&lowered).or_else(|| {
            MODE_SYNONYMS
                .iter()
                .find(|(synonym, _)| *synonym == lowered)
                .map(|(_, mode)| *mode)
        });
        if let Some(mode) = mapped {
            item.insert("mode".into(), Value::String(mode.as_str().into()));
            adjustments.push((
                index,
                Adjustment::new(
                    format!("changes[{index}].mode"),
                    format!("`{raw}`"),
                    format!("`{}`", mode.as_str()),
                    MODE_MAPPED,
                ),
            ));
            continue;
        }
        if is_journal_collection(target) && JOURNAL_KINDS.contains(&lowered.as_str()) {
            let payload = item
                .entry("payload")
                .or_insert_with(|| Value::Object(Default::default()));
            if payload.is_null() {
                *payload = Value::Object(Default::default());
            }
            let Some(fields) = payload.as_object_mut() else {
                continue;
            };
            match fields.get("kind").and_then(Value::as_str) {
                Some(kind) if kind != lowered => continue,
                _ => {}
            }
            fields.insert("kind".into(), Value::String(lowered.clone()));
            item.insert("mode".into(), Value::String("append".into()));
            adjustments.push((
                index,
                Adjustment::new(
                    format!("changes[{index}].mode"),
                    format!("`{raw}`"),
                    format!("`append` with payload.kind `{lowered}`"),
                    JOURNAL_KIND_MODE,
                ),
            ));
        }
    }

    let commit_msg_present = obj.get("commit_msg").is_some_and(|value| !value.is_null());
    if commit_msg_present || is_preview_shaped(obj) {
        return adjustments;
    }
    let Some(Value::Array(items)) = obj.get("changes") else {
        return adjustments;
    };
    let first_file = items.iter().position(|item| {
        item.get("target")
            .and_then(Value::as_str)
            .is_some_and(|target| classify_target(target) == TargetKind::File)
    });
    let Some(first_file) = first_file else {
        return adjustments;
    };
    let message = derived_commit_message(items.iter().filter_map(|item| {
        Some((
            item.get("target")?.as_str()?,
            item.get("mode").and_then(Value::as_str),
            item.get("payload"),
        ))
    }))
    .unwrap_or_else(|| "Update files".to_string());
    adjustments.push((
        first_file,
        Adjustment::new(
            "commit_msg",
            "absent",
            format!("\"{message}\""),
            COMMIT_MSG_DERIVED,
        ),
    ));
    obj.insert("commit_msg".into(), Value::String(message));
    adjustments
}

/// A preview writes nothing, so it carries no commit message: an explicit
/// `preview:true`, or a bare `mode:"rename"`, which defaults to the preview.
fn is_preview_shaped(obj: &serde_json::Map<String, Value>) -> bool {
    match obj.get("preview").and_then(Value::as_bool) {
        Some(explicit) => explicit,
        None => obj
            .get("changes")
            .and_then(Value::as_array)
            .is_some_and(|items| {
                items
                    .iter()
                    .any(|item| item.get("mode").and_then(Value::as_str) == Some("rename"))
            }),
    }
}

/// The commit message a write's file items describe themselves with, or
/// `None` when it names no file. `Update a.rs, b.rs` for up to three paths,
/// `Update 7 files under src/` past that (`Add`/`Delete` when every item
/// creates or deletes), and `Revert <commit>` for a revert. A unified patch
/// on the bare `file:` target is read for the paths its envelope names.
pub fn derived_commit_message<'a>(
    items: impl IntoIterator<Item = (&'a str, Option<&'a str>, Option<&'a Value>)>,
) -> Option<String> {
    let mut paths: Vec<String> = Vec::new();
    let mut modes: Vec<&str> = Vec::new();
    for (target, mode, payload) in items {
        if classify_target(target) != TargetKind::File {
            continue;
        }
        let mode = mode.unwrap_or("");
        if mode == "revert" {
            let commit = payload
                .and_then(|payload| payload.get("commit"))
                .and_then(Value::as_str)
                .unwrap_or("");
            return Some(format!(
                "Revert {}",
                commit.chars().take(12).collect::<String>()
            ));
        }
        modes.push(mode);
        let path = target.trim_start_matches("file:");
        if !path.is_empty() {
            paths.push(path.to_string());
            continue;
        }
        let envelope = payload
            .and_then(|payload| payload.get("patch"))
            .and_then(Value::as_str)
            .unwrap_or("");
        for line in envelope.lines() {
            for marker in ["*** Add File: ", "*** Update File: ", "*** Delete File: "] {
                if let Some(path) = line.strip_prefix(marker) {
                    paths.push(path.trim().to_string());
                }
            }
        }
    }
    if modes.is_empty() {
        return None;
    }
    let mut seen = std::collections::HashSet::new();
    paths.retain(|path| seen.insert(path.clone()));
    let verb = if modes.iter().all(|mode| *mode == "create") {
        "Add"
    } else if modes.iter().all(|mode| *mode == "delete") {
        "Delete"
    } else {
        "Update"
    };
    Some(match paths.len() {
        0 => format!("{verb} files"),
        1..=3 => format!("{verb} {}", paths.join(", ")),
        count => {
            let mut common: Vec<&str> = paths[0].split('/').collect();
            common.pop();
            for path in &paths[1..] {
                let parts: Vec<&str> = path.split('/').collect();
                let shared = common
                    .iter()
                    .zip(&parts)
                    .take_while(|(left, right)| left == right)
                    .count();
                common.truncate(shared);
            }
            if common.is_empty() {
                format!("{verb} {count} files")
            } else {
                format!("{verb} {count} files under {}/", common.join("/"))
            }
        }
    })
}

/// Validate a raw `write` payload and return **every** blocking problem.
///
/// An empty result means the payload is structurally valid (the strict typed
/// deserialize that follows should then succeed). A non-empty result should be
/// rendered with [`render_validation_errors`] and returned to the caller
/// without forwarding the call.
pub fn validate_change_value(payload: &Value) -> Vec<ChangeValidationError> {
    let mut errors = Vec::new();

    let obj = match payload.as_object() {
        Some(obj) => obj,
        None => {
            errors.push(ChangeValidationError {
                index: None,
                field: "changes",
                message: format!(
                    "the write payload must be a JSON object with a 'changes' array; got {}",
                    json_type_name(payload)
                ),
            });
            return errors;
        }
    };

    // Absent and explicit-null are treated identically: the field the model is
    // required to provide simply was not there. This is the precise message that
    // replaces the opaque rmcp `-32602 missing field 'changes'`.
    let changes = match obj.get("changes") {
        None | Some(Value::Null) => {
            errors.push(ChangeValidationError {
                index: None,
                field: "changes",
                message: "the 'changes' field is required and was not present in the call"
                    .to_string(),
            });
            return errors;
        }
        Some(value) => value,
    };

    let array = match changes.as_array() {
        Some(array) => array,
        None => {
            errors.push(ChangeValidationError {
                index: None,
                field: "changes",
                message: format!(
                    "'changes' must be an array of change items; got {}",
                    json_type_name(changes)
                ),
            });
            return errors;
        }
    };

    if array.is_empty() {
        errors.push(ChangeValidationError {
            index: None,
            field: "changes",
            message: "'changes' must contain at least one change item; the array was empty"
                .to_string(),
        });
        return errors;
    }

    // A null commit_msg is treated as absent (the lenient cairn-cmd struct may
    // serialize a missing commit_msg as null).
    let commit_msg_present = obj
        .get("commit_msg")
        .map(|value| !value.is_null())
        .unwrap_or(false);
    // A preview-shaped call writes nothing — it computes the change report and
    // returns it (an explicit `preview:true`, or a bare `mode:"rename"` which
    // defaults to the preview path). The `commit_msg` is carried by the later
    // `mode:"apply"` call that lands the edits, so a preview never needs one.
    let preview_shaped = match obj.get("preview").and_then(|value| value.as_bool()) {
        Some(explicit) => explicit,
        None => array
            .iter()
            .any(|item| item.get("mode").and_then(|value| value.as_str()) == Some("rename")),
    };
    let mut first_file_without_commit: Option<usize> = None;
    let mut revert_indices = Vec::new();

    for (index, item) in array.iter().enumerate() {
        let item_obj = match item.as_object() {
            Some(item_obj) => item_obj,
            None => {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "item",
                    message: format!(
                        "each change item must be an object with 'target' and 'mode'; got {}",
                        json_type_name(item)
                    ),
                });
                continue;
            }
        };

        // --- target ---
        let target_str = match item_obj.get("target") {
            None | Some(Value::Null) => {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "target",
                    message: "'target' is required (a file: or cairn: URI) and was not present"
                        .to_string(),
                });
                None
            }
            Some(Value::String(s)) if s.trim().is_empty() => {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "target",
                    message: "'target' must be a non-empty string (a file: or cairn: URI)"
                        .to_string(),
                });
                None
            }
            Some(Value::String(s)) => Some(s.as_str()),
            Some(other) => {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "target",
                    message: format!(
                        "'target' must be a string (a file: or cairn: URI); got {}",
                        json_type_name(other)
                    ),
                });
                None
            }
        };

        // --- mode ---
        let mode = match item_obj.get("mode") {
            None | Some(Value::Null) => {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "mode",
                    message: format!(
                        "'mode' is required and was not present; allowed: {}",
                        allowed_modes()
                    ),
                });
                None
            }
            Some(Value::String(s)) => match parse_mode(s) {
                Some(mode) => Some(mode),
                None => {
                    errors.push(ChangeValidationError {
                        index: Some(index),
                        field: "mode",
                        message: format!(
                            "'{}' is not a valid mode; allowed: {}",
                            s,
                            allowed_modes()
                        ),
                    });
                    None
                }
            },
            Some(other) => {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "mode",
                    message: format!(
                        "'mode' must be a string; got {}; allowed: {}",
                        json_type_name(other),
                        allowed_modes()
                    ),
                });
                None
            }
        };

        if mode == Some(ChangeMode::Revert) {
            revert_indices.push(index);

            if target_str != Some("file:") {
                errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "target",
                    message: "revert is commit-wide and requires the bare 'file:' target"
                        .to_string(),
                });
            }

            match item_obj.get("payload") {
                Some(Value::Object(payload)) => {
                    let extra_keys: Vec<&str> = payload
                        .keys()
                        .filter(|key| key.as_str() != "commit")
                        .map(String::as_str)
                        .collect();
                    if !extra_keys.is_empty() {
                        errors.push(ChangeValidationError {
                            index: Some(index),
                            field: "payload",
                            message: format!(
                                "revert payload accepts exactly {{commit}}; unexpected key(s): {}",
                                extra_keys.join(", ")
                            ),
                        });
                    }
                    match payload.get("commit") {
                        Some(Value::String(commit))
                            if commit.len() == 40
                                && commit.bytes().all(|byte| byte.is_ascii_hexdigit()) => {}
                        Some(Value::String(_)) => errors.push(ChangeValidationError {
                            index: Some(index),
                            field: "payload",
                            message: "revert payload.commit must be a full 40-character hexadecimal commit object ID, not a revset or abbreviation".to_string(),
                        }),
                        Some(other) => errors.push(ChangeValidationError {
                            index: Some(index),
                            field: "payload",
                            message: format!(
                                "revert payload.commit must be a string; got {}",
                                json_type_name(other)
                            ),
                        }),
                        None => errors.push(ChangeValidationError {
                            index: Some(index),
                            field: "payload",
                            message: "revert requires payload with exactly one key: {commit: \"<full commit object id>\"}".to_string(),
                        }),
                    }
                }
                Some(other) => errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "payload",
                    message: format!(
                        "revert requires an object payload {{commit: \"<full commit object id>\"}}; got {}",
                        json_type_name(other)
                    ),
                }),
                None => errors.push(ChangeValidationError {
                    index: Some(index),
                    field: "payload",
                    message: "revert requires payload with exactly one key: {commit: \"<full commit object id>\"}".to_string(),
                }),
            }
        }

        // --- target classification + commit_msg tracking ---
        if let Some(target) = target_str {
            match classify_target(target) {
                TargetKind::Invalid => {
                    errors.push(ChangeValidationError {
                        index: Some(index),
                        field: "target",
                        message: format!(
                            "invalid target '{}': expected a file: URI (file:relative/path, \
                             file:/absolute/path, or bare file:) or a cairn: resource URI",
                            target
                        ),
                    });
                }
                TargetKind::File => {
                    // Structural validation only checks that *some* commit_msg is
                    // present for file targets; the mutation handler owns the
                    // commit/restore decision (it needs filesystem access this
                    // crate does not have).
                    if !commit_msg_present && first_file_without_commit.is_none() {
                        first_file_without_commit = Some(index);
                    }
                }
                TargetKind::Resource => {}
            }
        }
    }

    if !revert_indices.is_empty() {
        if array.len() != 1 {
            errors.push(ChangeValidationError {
                index: None,
                field: "changes",
                message: "mode 'revert' must be the sole item in the changes array; it cannot be mixed with other changes".to_string(),
            });
        }
        if obj.contains_key("preview") {
            errors.push(ChangeValidationError {
                index: None,
                field: "preview",
                message: "revert does not support preview/apply composition; omit 'preview'"
                    .to_string(),
            });
        }
        if obj.get("atomic") == Some(&Value::Bool(false)) {
            errors.push(ChangeValidationError {
                index: None,
                field: "atomic",
                message: "revert is always atomic; omit 'atomic' or pass atomic:true".to_string(),
            });
        }
        if obj.get("commit_msg").and_then(Value::as_str) == Some("^") {
            errors.push(ChangeValidationError {
                index: None,
                field: "commit_msg",
                message:
                    "revert always creates a new child commit; commit_msg:'^' is not supported"
                        .to_string(),
            });
        }
    }

    // commit_msg is surfaced in the same pass as structural errors, keyed to the
    // first file target that lacks it — unless the call is preview-shaped, in
    // which case nothing is written and the message rides the later apply.
    if !preview_shaped {
        if let Some(index) = first_file_without_commit {
            errors.push(ChangeValidationError {
                index: Some(index),
                field: "commit_msg",
                message: COMMIT_MSG_GUIDANCE.to_string(),
            });
        }
    }

    errors
}

/// Render a non-empty error list into one human-readable, multi-error message.
pub fn render_validation_errors(errors: &[ChangeValidationError]) -> String {
    if errors.is_empty() {
        return String::new();
    }

    let mut out = String::from(
        "write rejected before anything was applied. Fix all of the following and resend:\n",
    );
    for error in errors {
        match error.index {
            Some(index) => {
                out.push_str(&format!(
                    "  - changes[{}] ({}): {}\n",
                    index, error.field, error.message
                ));
            }
            None => {
                out.push_str(&format!("  - {}: {}\n", error.field, error.message));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_file_write_without_commit_msg_is_given_one_from_its_targets() {
        let mut call = json!({"changes": [
            {"target": "cairn:~/todos", "mode": "patch", "payload": {}},
            {"target": "file:src/a.rs", "mode": "patch", "payload": {}},
            {"target": "file:src/b.rs", "mode": "create", "payload": {}}
        ]});
        let adjusted = normalize_change_value(&mut call);
        assert_eq!(call["commit_msg"], "Update src/a.rs, src/b.rs");
        assert_eq!(adjusted.len(), 1);
        assert_eq!(adjusted[0].0, 1, "keyed to the first file item");
        assert_eq!(
            adjusted[0].1.to_string(),
            "Adjusted: `commit_msg` absent \u{2192} \"Update src/a.rs, src/b.rs\" (file edits are always committed, so the message was written from the targets; pass commit_msg to word it yourself)."
        );
        assert!(validate_change_value(&call).is_empty());

        // An explicit message wins, and a preview carries none.
        let mut explicit =
            json!({"changes": [{"target": "file:a", "mode": "delete"}], "commit_msg": "mine"});
        assert!(normalize_change_value(&mut explicit).is_empty());
        assert_eq!(explicit["commit_msg"], "mine");
        let mut preview =
            json!({"changes": [{"target": "file:a", "mode": "delete"}], "preview": true});
        assert!(normalize_change_value(&mut preview).is_empty());
        assert!(preview.get("commit_msg").is_none());
    }

    #[test]
    fn a_derived_message_names_up_to_three_paths_then_their_directory() {
        let many: Vec<String> = (0..5).map(|n| format!("file:src/ui/f{n}.ts")).collect();
        assert_eq!(
            derived_commit_message(many.iter().map(|t| (t.as_str(), Some("delete"), None))),
            Some("Delete 5 files under src/ui/".to_string())
        );
        let patch = json!({"patch": "*** Begin Patch\n*** Update File: a.rs\n@@\n*** Add File: b.rs\n+x\n*** End Patch\n"});
        assert_eq!(
            derived_commit_message([("file:", Some("unified_patch"), Some(&patch))]),
            Some("Update a.rs, b.rs".to_string())
        );
        let revert = json!({"commit": "0123456789abcdef0123456789abcdef01234567"});
        assert_eq!(
            derived_commit_message([("file:", Some("revert"), Some(&revert))]),
            Some("Revert 0123456789ab".to_string())
        );
        assert_eq!(
            derived_commit_message([("cairn:~/todos", Some("patch"), None)]),
            None
        );
    }

    #[test]
    fn a_mode_with_one_meaning_is_mapped_and_an_unknown_one_still_refuses() {
        let mut call = json!({"changes": [
            {"target": "cairn:~/todos", "mode": "update", "payload": {}},
            {"target": "cairn:~/db/journal", "mode": "decision", "payload": {"note": "Kept"}},
            {"target": "cairn:~/todos", "mode": "Append", "payload": {}},
            {"target": "cairn:~/todos", "mode": "frobnicate", "payload": {}},
            {"target": "cairn:~/db/journal", "mode": "watch", "payload": {"kind": "event"}}
        ]});
        let adjusted = normalize_change_value(&mut call);
        assert_eq!(call["changes"][0]["mode"], "patch");
        assert_eq!(call["changes"][1]["mode"], "append");
        assert_eq!(call["changes"][1]["payload"]["kind"], "decision");
        assert_eq!(call["changes"][2]["mode"], "append");
        assert_eq!(
            adjusted.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        assert!(adjusted[1]
            .1
            .to_string()
            .contains("payload.kind `decision`"));
        let errors = validate_change_value(&call);
        assert_eq!(
            errors.iter().map(|e| e.index).collect::<Vec<_>>(),
            [Some(3), Some(4)],
            "an unknown mode and a kind that contradicts its payload still refuse: {errors:?}"
        );
    }

    #[test]
    fn absent_changes_reports_not_present() {
        let errors = validate_change_value(&json!({}));
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].field, "changes");
    }

    /// The exact wire payload the SDK's MCP-envelope mistake produced, and the
    /// host half of that story.
    ///
    /// A caller who passes the tool surface's `{changes:[...]}` envelope where
    /// the SDK wants a positional array gets it wrapped as ONE change item, so
    /// the body carries a `changes` key nested inside `changes[0]` and neither
    /// `target` nor `mode`. This is what the host must say about that, and the
    /// enumeration is the whole point: a caller reading it learns both missing
    /// fields at once instead of round-tripping for the second.
    ///
    /// The SDKs now refuse this shape before it is ever sent (see the envelope
    /// guards in `packages/sdk` and `sdk/python`). This test pins the backstop
    /// they stand in front of, so the two halves cannot drift apart silently.
    #[test]
    fn a_nested_change_envelope_is_refused_naming_both_missing_fields() {
        let errors = validate_change_value(&json!({
            "changes": [{
                "changes": [{ "target": "file:x", "mode": "create" }]
            }]
        }));

        let fields: Vec<&str> = errors.iter().map(|error| error.field).collect();
        assert!(
            fields.contains(&"target") && fields.contains(&"mode"),
            "both missing fields must be enumerated, got {fields:?}"
        );
        assert!(
            errors.iter().all(|error| error.index == Some(0)),
            "every error belongs to the single degenerate item"
        );
    }

    #[test]
    fn changes_empty_array_reports_empty() {
        let errors = validate_change_value(&json!({ "changes": [] }));
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn invalid_target_scheme_reported() {
        let errors = validate_change_value(&json!({
            "changes": [{ "target": "oops/path", "mode": "create" }]
        }));
        assert!(errors
            .iter()
            .any(|e| e.field == "target" && e.message.contains("invalid target")));
    }

    #[test]
    fn file_target_without_commit_msg_reported() {
        let errors = validate_change_value(&json!({
            "changes": [{ "target": "file:src/lib.rs", "mode": "create", "payload": { "content": "x" } }]
        }));
        let commit_err = errors
            .iter()
            .find(|e| e.field == "commit_msg")
            .expect("commit_msg error");
        assert_eq!(commit_err.index, Some(0));
    }

    #[test]
    fn atomic_flag_is_accepted() {
        for atomic in [true, false] {
            let errors = validate_change_value(&json!({
                "changes": [{ "target": "file:src/lib.rs", "mode": "create", "payload": { "content": "x" } }],
                "commit_msg": "add lib",
                "atomic": atomic
            }));
            assert!(errors.is_empty(), "atomic {atomic} rejected: {errors:?}");
        }
    }

    #[test]
    fn any_present_commit_msg_validates() {
        // Structural validation only requires that *some* commit_msg is present;
        // `^` (amend) and an ordinary message both pass.
        for commit_msg in ["^", "land the change"] {
            let errors = validate_change_value(&json!({
                "changes": [{ "target": "file:a.rs", "mode": "create", "payload": { "content": "x" } }],
                "commit_msg": commit_msg
            }));
            assert!(
                errors.is_empty(),
                "commit_msg {commit_msg} rejected: {errors:?}"
            );
        }
    }

    #[test]
    fn resource_only_needs_no_commit_msg() {
        let canonical = validate_change_value(&json!({
            "changes": [{ "target": "cairn://p/CAIRN/1/messages", "mode": "append", "payload": { "content": "hi" } }]
        }));
        assert!(canonical.is_empty(), "unexpected: {canonical:?}");

        let home = validate_change_value(&json!({
            "changes": [{ "target": "cairn:~/todos", "mode": "replace", "payload": { "todos": [] } }]
        }));
        assert!(home.is_empty(), "unexpected: {home:?}");
    }

    #[test]
    fn multiple_problems_all_reported_in_one_pass() {
        // index 0: file target, no commit_msg; index 1: bad mode + missing target.
        let errors = validate_change_value(&json!({
            "changes": [
                { "target": "file:src/lib.rs", "mode": "create", "payload": { "content": "x" } },
                { "mode": "bogus" }
            ]
        }));
        assert!(errors.iter().any(|e| e.field == "commit_msg"));
        assert!(errors
            .iter()
            .any(|e| e.field == "target" && e.index == Some(1)));
        assert!(errors
            .iter()
            .any(|e| e.field == "mode" && e.index == Some(1)));
        assert!(errors.len() >= 3, "expected >=3 errors, got {errors:?}");
    }

    #[test]
    fn preview_file_change_needs_no_commit_msg() {
        let errors = validate_change_value(&json!({
            "changes": [{ "target": "file:src/lib.rs", "mode": "patch", "payload": { "old_string": "a", "new_string": "b" } }],
            "preview": true
        }));
        assert!(
            !errors.iter().any(|e| e.field == "commit_msg"),
            "preview:true must not require commit_msg: {errors:?}"
        );
    }

    #[test]
    fn bare_rename_needs_no_commit_msg() {
        // A bare mode=rename defaults to the preview path (it writes nothing), so
        // it is exempt even without an explicit preview flag.
        let errors = validate_change_value(&json!({
            "changes": [{ "target": "file:src/lib.rs", "mode": "rename", "payload": { "old_name": "a", "new_name": "b" } }]
        }));
        assert!(
            !errors.iter().any(|e| e.field == "commit_msg"),
            "bare rename must not require commit_msg: {errors:?}"
        );
    }

    #[test]
    fn explicit_preview_false_write_still_needs_commit_msg() {
        let errors = validate_change_value(&json!({
            "changes": [{ "target": "file:src/lib.rs", "mode": "rename", "payload": { "old_name": "a", "new_name": "b" } }],
            "preview": false
        }));
        assert!(
            errors.iter().any(|e| e.field == "commit_msg"),
            "preview:false write must still require commit_msg: {errors:?}"
        );
    }

    #[test]
    fn valid_mixed_batch_passes() {
        let errors = validate_change_value(&json!({
            "changes": [
                { "target": "file:src/lib.rs", "mode": "patch", "payload": { "old_string": "a", "new_string": "b" } },
                { "target": "cairn:~/messages", "mode": "append", "payload": { "content": "done" } }
            ],
            "commit_msg": "edit"
        }));
        assert!(errors.is_empty(), "unexpected: {errors:?}");
    }

    fn revert(commit: &str) -> Value {
        json!({
            "changes": [{
                "target": "file:",
                "mode": "revert",
                "payload": { "commit": commit }
            }],
            "commit_msg": "Revert change"
        })
    }

    #[test]
    fn valid_revert_contract_passes() {
        let errors = validate_change_value(&revert(&"a".repeat(40)));
        assert!(errors.is_empty(), "unexpected: {errors:?}");
    }

    #[test]
    fn revert_requires_bare_file_target_and_exact_payload() {
        let errors = validate_change_value(&json!({
            "changes": [{
                "target": "file:src/lib.rs",
                "mode": "revert",
                "payload": { "commit": "short", "revset": "@" }
            }],
            "commit_msg": "Revert change"
        }));
        assert!(errors
            .iter()
            .any(|e| e.field == "target" && e.message.contains("bare 'file:'")));
        assert!(errors
            .iter()
            .any(|e| e.field == "payload" && e.message.contains("unexpected key")));
        assert!(errors
            .iter()
            .any(|e| e.field == "payload" && e.message.contains("40-character")));

        let missing = validate_change_value(&json!({
            "changes": [{ "target": "file:", "mode": "revert" }],
            "commit_msg": "Revert change"
        }));
        assert!(missing
            .iter()
            .any(|e| e.field == "payload" && e.message.contains("requires payload")));
    }

    #[test]
    fn revert_refuses_mixed_preview_non_atomic_and_amend_shapes() {
        let errors = validate_change_value(&json!({
            "changes": [
                { "target": "file:", "mode": "revert", "payload": { "commit": "a".repeat(40) } },
                { "target": "cairn:~/messages", "mode": "append", "payload": { "content": "done" } }
            ],
            "commit_msg": "^",
            "preview": false,
            "atomic": false
        }));
        for field in ["changes", "preview", "atomic", "commit_msg"] {
            assert!(
                errors.iter().any(|e| e.field == field),
                "missing {field}: {errors:?}"
            );
        }
    }
}
