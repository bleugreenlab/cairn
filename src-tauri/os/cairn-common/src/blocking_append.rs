//! Which `write` appends block: the one classifier the host (to group and run
//! them) and every sender and the host's answer bound (to size how long they
//! wait) share.
//!
//! A blocking append holds its call until something outside Cairn's control
//! finishes: a delegated task returns, a user answers, the operator acts on a
//! request. Such a call has no host-side bound of its own, so the answer
//! bound must not undercut it (`host_answer_bound`, in the callback contract,
//! reads this module).
//! What blocks, read from the handlers that serve each kind:
//!
//! | Append to | Kind | Waits for | Unless |
//! |---|---|---|---|
//! | a node's or task's `tasks` (nested tasks included), a thread's or child thread's `tasks` | `Tasks` | the child tasks' results (inline, then a durable suspend) | `background`/`runInBackground: true` |
//! | a node's or thread's `calls` | `Calls` | the calls' results | `background`/`runInBackground: true` |
//! | a node's, task's, thread's or child thread's `questions` | `Questions` | the answer (inline, then a durable suspend) | `blocking: false`, `background: true`, or an `ordinal` |
//! | `cairn://requests` | `Requests` | the operator's outcome | `wait: false`; a kind other than `fenced_command` or `secret_slot` waits only with `wait: true` |
//!
//! A home- or project-relative target (`cairn:~/tasks`, `cairn:@/<thread>/questions`)
//! is classified by resolving it against a stand-in home first: its kind does
//! not depend on whose home it is, and the shim forwards the shorthand
//! verbatim for the host to resolve, so a sender only ever sees the shorthand.

use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

/// What a blocking append waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockingKind {
    Tasks,
    Calls,
    Questions,
    /// A `cairn://requests` filing whose call waits for its outcome.
    Requests,
}

/// A canonical home no target ever names, against which a relative target
/// resolves to a shape of the same kind.
const STAND_IN_PROJECT: &str = "cairn://p/blocking-classifier";
const STAND_IN_HOME: &str = "cairn://p/blocking-classifier/1/1/node";

pub fn settings_filing_waits(payload: &Value) -> Result<bool, String> {
    match payload.get("wait") {
        None => Ok(true),
        Some(Value::Bool(wait)) => Ok(*wait),
        Some(_) => Err("Invalid settings draft: wait must be true or false".into()),
    }
}

pub fn settings_patch_draft<'a>(
    resource: &CairnResource,
    payload: &'a Value,
) -> Option<(cairn_uri::SettingsSection, &'a Value)> {
    use cairn_uri::SettingsSection;
    match resource {
        CairnResource::SettingsSection { section }
            if matches!(
                section,
                SettingsSection::Storage | SettingsSection::Accounts
            ) || crate::requests::document_settings_draft(*section) =>
        {
            Some((*section, payload))
        }
        CairnResource::Settings if payload.as_object().is_some_and(|doc| doc.len() == 1) => payload
            .get("storage")
            .map(|draft| (SettingsSection::Storage, draft)),
        _ => None,
    }
}

pub fn waiting_settings_patch(target: &str, payload: Option<&Value>) -> bool {
    parse_uri(target)
        .and_then(|resource| settings_patch_draft(&resource, payload?))
        .is_some_and(|(_, draft)| settings_filing_waits(draft) == Ok(true))
}

/// The kind of blocking group an item joins, if it is a blocking append: an
/// append to a tasks, calls or questions collection, or a waiting request
/// filing. A malformed request `wait` is not blocking, so the ordinary filing
/// path refuses it by name. This groups the item; whether its call actually
/// waits is [`append_waits`].
pub fn blocking_append_kind(
    target: &str,
    is_append: bool,
    payload: Option<&Value>,
) -> Option<BlockingKind> {
    if !is_append {
        return None;
    }
    let resource = parse_uri(&stand_in_canonical(target))?;
    if matches!(resource, CairnResource::Requests) {
        let waits = payload.is_some_and(|payload| request_filing_waits(payload) == Ok(true));
        return waits.then_some(BlockingKind::Requests);
    }
    // A thread addresses these collections beneath its own name; the
    // resolver turns `<thread>/tasks` into `NodeTasks`, as read and write
    // dispatch do.
    match cairn_uri::delegate_thread_descendant(resource).ok()? {
        CairnResource::NodeTasks { .. } => Some(BlockingKind::Tasks),
        CairnResource::NodeCalls { .. } => Some(BlockingKind::Calls),
        // A sub-agent task's `cairn:~/questions` resolves beneath its parent
        // node; the ask itself is raised as the calling run either way.
        CairnResource::NodeQuestions { .. }
        | CairnResource::ThreadQuestions { .. }
        | CairnResource::TaskQuestions { .. } => Some(BlockingKind::Questions),
        _ => None,
    }
}

/// Whether an append of `kind` with `payload` holds its call for a result.
/// A background task or call and a non-blocking question return at once.
pub fn append_waits(kind: BlockingKind, payload: Option<&Value>) -> bool {
    let flag = |key: &str| {
        payload
            .and_then(|payload| payload.get(key))
            .and_then(Value::as_bool)
    };
    match kind {
        BlockingKind::Tasks | BlockingKind::Calls => !flag("background")
            .or_else(|| flag("runInBackground"))
            .or_else(|| flag("run_in_background"))
            .unwrap_or(false),
        BlockingKind::Questions => match (flag("blocking"), flag("background")) {
            (Some(blocking), _) => blocking,
            (None, Some(background)) => !background,
            (None, None) => payload
                .and_then(|payload| payload.get("ordinal"))
                .is_none_or(Value::is_null),
        },
        // Classified as blocking only when it waits.
        BlockingKind::Requests => true,
    }
}

/// Whether a `cairn://requests` filing holds its call for the outcome: its
/// `wait`, or by default whether its kind is one only the operator's own shell
/// can act on (`fenced_command`, `secret_slot`).
pub fn request_filing_waits(payload: &Value) -> Result<bool, String> {
    use crate::requests::RequestKind;
    match payload.get("wait") {
        None => Ok(matches!(
            payload.get("kind").and_then(Value::as_str),
            Some(kind) if kind == RequestKind::FencedCommand.as_str()
                || kind == RequestKind::SecretSlot.as_str()
        )),
        Some(Value::Bool(wait)) => Ok(*wait),
        Some(other) => Err(format!(
            "Invalid request filing: `wait` must be true or false (whether this call holds for the request's outcome), not {other}"
        )),
    }
}

/// True if a `write` payload holds an append whose call waits on something
/// with no host-side bound: a blocking append that [`append_waits`].
pub fn change_has_blocking_append(payload: &Value) -> bool {
    let Some(changes) = payload.get("changes").and_then(Value::as_array) else {
        return false;
    };
    changes.iter().any(|item| {
        let target = item
            .get("target")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mode = item.get("mode").and_then(Value::as_str);
        let payload = item.get("payload");
        (mode == Some("patch") && waiting_settings_patch(target, payload))
            || blocking_append_kind(target, mode == Some("append"), payload)
                .is_some_and(|kind| append_waits(kind, payload))
    })
}

/// `target` with a home- or project-relative prefix replaced by the stand-in.
fn stand_in_canonical(target: &str) -> String {
    if let Some(suffix) = cairn_uri::home_relative_suffix(target) {
        return if suffix.is_empty() || suffix.starts_with('?') {
            format!("{STAND_IN_HOME}{suffix}")
        } else {
            format!("{STAND_IN_HOME}/{suffix}")
        };
    }
    if let Some(suffix) = cairn_uri::project_relative_suffix(target) {
        return format!("{STAND_IN_PROJECT}/{suffix}");
    }
    target.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn backups_patch_waits_by_default_but_not_when_detached() {
        for (extra, waits) in [(json!({}), true), (json!({"wait": false}), false)] {
            let mut payload = extra;
            payload["value"] = json!({});
            assert_eq!(
                change_has_blocking_append(&json!({"changes": [{
                    "target": "cairn://settings/storage", "mode": "patch", "payload": payload
                }]})),
                waits
            );
        }
    }

    fn classify(target: &str, mode: &str, payload: Value) -> Option<(BlockingKind, bool)> {
        let payload = Some(&payload);
        blocking_append_kind(target, mode == "append", payload)
            .map(|kind| (kind, append_waits(kind, payload)))
    }

    /// Every blocking collection, canonical and relative, for each kind of
    /// home; what does not wait; and near misses that are not blocking.
    #[test]
    fn one_table_classifies_every_blocking_append() {
        use BlockingKind::*;
        let task = json!({"description": "d", "prompt": "p"});
        let ask = json!({"questions": [{"question": "q?"}]});
        /// `(target, mode, payload, expected kind and whether it waits)`.
        type Row = (
            &'static str,
            &'static str,
            Value,
            Option<(BlockingKind, bool)>,
        );
        let rows: Vec<Row> = vec![
            // Node home.
            (
                "cairn://p/cairn/1/1/builder/tasks",
                "append",
                task.clone(),
                Some((Tasks, true)),
            ),
            ("cairn:~/tasks", "append", task.clone(), Some((Tasks, true))),
            ("cairn:~/calls", "append", task.clone(), Some((Calls, true))),
            (
                "cairn://p/cairn/1/1/builder/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            (
                "cairn:~/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            // Task home, nested tasks included.
            (
                "cairn://p/cairn/1/1/builder/task/explore/tasks",
                "append",
                task.clone(),
                Some((Tasks, true)),
            ),
            (
                "cairn://p/cairn/1/1/builder/task/explore/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            // Thread and child thread homes.
            (
                "cairn://p/cairn/harness/tasks",
                "append",
                task.clone(),
                Some((Tasks, true)),
            ),
            (
                "cairn://p/cairn/harness/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            (
                "cairn://p/cairn/harness/refusals/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            (
                "cairn:@/harness/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            // Operator requests.
            (
                "cairn://requests",
                "append",
                json!({"kind": "fenced_command", "command": "x"}),
                Some((Requests, true)),
            ),
            (
                "cairn://requests",
                "append",
                json!({"kind": "secret_slot"}),
                Some((Requests, true)),
            ),
            (
                "cairn://requests",
                "append",
                json!({"kind": "rebuild", "wait": true}),
                Some((Requests, true)),
            ),
            (
                "cairn://requests",
                "append",
                json!({"kind": "fenced_command", "wait": false}),
                None,
            ),
            (
                "cairn://requests",
                "append",
                json!({"kind": "rebuild"}),
                None,
            ),
            (
                "cairn://requests",
                "append",
                json!({"kind": "fenced_command", "wait": "yes"}),
                None,
            ),
            // Grouped as blocking, but the call does not wait.
            (
                "cairn:~/tasks",
                "append",
                json!({"description": "d", "prompt": "p", "background": true}),
                Some((Tasks, false)),
            ),
            (
                "cairn:~/tasks",
                "append",
                json!({"description": "d", "prompt": "p", "runInBackground": true}),
                Some((Tasks, false)),
            ),
            (
                "cairn:~/calls",
                "append",
                json!({"prompt": "p", "background": true}),
                Some((Calls, false)),
            ),
            (
                "cairn:~/questions",
                "append",
                json!({"questions": [], "blocking": false}),
                Some((Questions, false)),
            ),
            (
                "cairn:~/questions",
                "append",
                json!({"questions": [], "background": true}),
                Some((Questions, false)),
            ),
            (
                "cairn:~/questions",
                "append",
                json!({"questions": [], "ordinal": 3}),
                Some((Questions, false)),
            ),
            (
                "cairn:~/questions",
                "append",
                json!({"questions": [], "blocking": true}),
                Some((Questions, true)),
            ),
            // Near misses.
            ("cairn:~/tasks", "patch", task.clone(), None),
            ("cairn:~/tasks", "create", task.clone(), None),
            ("cairn:~/todos", "append", json!({"todos": []}), None),
            ("cairn:~/messages", "append", json!({"content": "hi"}), None),
            (
                "cairn:~/tasks/explore",
                "append",
                json!({"content": "hi"}),
                None,
            ),
            ("file:tasks", "append", task.clone(), None),
            ("cairn:~", "append", task.clone(), None),
        ];
        for (target, mode, payload, expected) in rows {
            assert_eq!(classify(target, mode, payload), expected, "{target} {mode}");
        }
    }

    #[test]
    fn a_write_blocks_when_any_append_in_it_waits() {
        let write = |changes: Value| json!({ "changes": changes });
        assert!(change_has_blocking_append(&write(json!([
            {"target": "cairn:~/todos", "mode": "append", "payload": {}},
            {"target": "cairn:~/tasks", "mode": "append", "payload": {"prompt": "p"}},
        ]))));
        assert!(!change_has_blocking_append(&write(json!([
            {"target": "cairn:~/tasks", "mode": "append", "payload": {"prompt": "p", "background": true}},
        ]))));
        assert!(!change_has_blocking_append(
            &json!({"paths": ["cairn:~/tasks"]})
        ));
    }
}
