use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockingKind {
    Tasks,
    AgentCalls,
    Questions,
    Requests,
}

const STAND_IN_PROJECT: &str = "cairn://p/blocking-classifier";
const STAND_IN_HOME: &str = "cairn://p/blocking-classifier/1/1/node";

pub fn settings_filing_waits(payload: &Value) -> Result<bool, String> {
    match payload.get("wait") {
        None => Ok(true),
        Some(Value::Bool(wait)) => Ok(*wait),
        Some(_) => Err("Invalid settings draft: wait must be true or false".into()),
    }
}

pub struct SettingsPatchDraft<'a> {
    pub project: Option<String>,
    pub section: cairn_uri::SettingsSection,
    pub payload: &'a Value,
}

pub fn settings_patch_draft<'a>(
    resource: &CairnResource,
    payload: &'a Value,
) -> Option<SettingsPatchDraft<'a>> {
    let (project, section) = match resource {
        CairnResource::SettingsSection { section } => (None, *section),
        CairnResource::ProjectSettingsSection { project, section } => {
            (Some(project.clone()), *section)
        }
        _ => return None,
    };
    crate::requests::SectionAdapter::from(section)
        .files_draft()
        .then_some(SettingsPatchDraft {
            project,
            section,
            payload,
        })
}

pub fn waiting_settings_patch(target: &str, payload: Option<&Value>) -> bool {
    parse_uri(&stand_in_canonical(target))
        .and_then(|resource| settings_patch_draft(&resource, payload?))
        .is_some_and(|draft| settings_filing_waits(draft.payload) == Ok(true))
}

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
    match cairn_uri::delegate_thread_descendant(resource).ok()? {
        CairnResource::NodeTasks { .. } => Some(BlockingKind::Tasks),
        CairnResource::NodeAgentCalls { .. } => Some(BlockingKind::AgentCalls),
        CairnResource::NodeQuestions { .. }
        | CairnResource::ThreadQuestions { .. }
        | CairnResource::TaskQuestions { .. } => Some(BlockingKind::Questions),
        _ => None,
    }
}

pub fn append_waits(kind: BlockingKind, payload: Option<&Value>) -> bool {
    let flag = |key: &str| {
        payload
            .and_then(|payload| payload.get(key))
            .and_then(Value::as_bool)
    };
    match kind {
        BlockingKind::Tasks | BlockingKind::AgentCalls => !flag("background")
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
        BlockingKind::Requests => true,
    }
}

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
    fn settings_draft_patch_waits_by_default_but_not_when_detached() {
        for (target, value) in [
            ("cairn://settings/storage", json!({})),
            ("cairn://settings/github", json!({"connect": true})),
            ("cairn://p/cairn/settings/channels", json!({})),
            ("cairn:@/settings/channels", json!({})),
        ] {
            for (extra, waits) in [(json!({}), true), (json!({"wait": false}), false)] {
                let mut payload = extra;
                payload["value"] = value.clone();
                assert_eq!(
                    change_has_blocking_append(&json!({"changes": [{
                        "target": target, "mode": "patch", "payload": payload
                    }]})),
                    waits
                );
            }
        }
    }

    #[test]
    fn owned_settings_wait_only_at_the_section_address() {
        for section in cairn_uri::SettingsSection::ALL
            .into_iter()
            .filter(|section| crate::requests::owned_settings_draft(*section))
        {
            let target = format!("cairn://settings/{}", section.as_str());
            assert!(waiting_settings_patch(&target, Some(&json!({"value": {}}))));
            assert!(!waiting_settings_patch(
                &target,
                Some(&json!({"value": {}, "wait": false})),
            ));
            assert!(!waiting_settings_patch(
                "cairn://settings",
                Some(&json!({(section.as_str()): {"value": {}, "wait": true}})),
            ));
        }
    }

    fn classify(target: &str, mode: &str, payload: Value) -> Option<(BlockingKind, bool)> {
        let payload = Some(&payload);
        blocking_append_kind(target, mode == "append", payload)
            .map(|kind| (kind, append_waits(kind, payload)))
    }

    #[test]
    fn one_table_classifies_every_blocking_append() {
        use BlockingKind::*;
        let task = json!({"description": "d", "prompt": "p"});
        let ask = json!({"questions": [{"question": "q?"}]});
        type Row = (
            &'static str,
            &'static str,
            Value,
            Option<(BlockingKind, bool)>,
        );
        let rows: Vec<Row> = vec![
            (
                "cairn://p/cairn/1/1/builder/tasks",
                "append",
                task.clone(),
                Some((Tasks, true)),
            ),
            ("cairn:~/tasks", "append", task.clone(), Some((Tasks, true))),
            (
                "cairn:~/agent-calls",
                "append",
                task.clone(),
                Some((AgentCalls, true)),
            ),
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
            (
                "cairn://p/cairn/t/harness/tasks",
                "append",
                task.clone(),
                Some((Tasks, true)),
            ),
            (
                "cairn://p/cairn/t/harness/questions",
                "append",
                ask.clone(),
                Some((Questions, true)),
            ),
            (
                "cairn://p/cairn/t/harness/refusals/questions",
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
                "cairn:~/agent-calls",
                "append",
                json!({"prompt": "p", "background": true}),
                Some((AgentCalls, false)),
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
