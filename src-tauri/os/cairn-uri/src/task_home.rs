use crate::types::{fold_task_path, PROJECT_SCOPE, TASK_PATH_SEPARATOR};

pub const TASK_ABSENT_SEGMENTS: &[&str] = &[
    "wakes",
    "agent-calls",
    "progress",
    "eras",
    "pages",
    "repl",
    "symbols",
    "diff",
    "impact",
    "rebase",
    "upstream-sync",
    "preview",
    "scratch",
    "tools",
];

pub fn task_absent_refusal(owner: &str, task: &str, segment: &str, rest: &str) -> Option<String> {
    let text = match segment {
        "wakes" => format!(
            "A sub-agent task has no wakes of its own: its turn ends by returning to its parent, \
             so nothing can resume it later. Wait inside your turn with run waitFor instead \
             (a duration, a terminal's output or exit, or a check request settling), or return \
             and let the node that owns you subscribe at {owner}/wakes."
        ),
        "agent-calls" => format!(
            "A sub-agent task has no agent calls of its own: they are spawned and owned by a \
             node. Delegate from here with cairn:~/tasks, or return and let the node that owns \
             you spawn the call at {owner}/agent-calls."
        ),
        "progress" => format!(
            "Workflow progress belongs to the workflow node, not to a sub-agent task: read it at \
             {owner}/progress."
        ),
        "eras" => format!(
            "Eras summarize a thread session's compacted history, and a sub-agent task has none. \
             Your own transcript is at {task}/chat."
        ),
        "scratch" => format!(
            "A sub-agent task shares its owner's scratch. Use {owner}/scratch{rest} (cairn:~/scratch already resolves there)."
        ),
        "tools" => format!(
            "A sub-agent task owns no tools. Use {owner}/tools{rest} (cairn:~/tools already resolves there)."
        ),
        "pages" => format!(
            "Pages belong to a thread or, as drafts, to an issue node; a sub-agent task owns none. \
             The ones you can reach are at {owner}/pages{rest}."
        ),
        "repl" => "A sub-agent task cannot open a REPL session of its own yet (cairn/8478). Run \
             inline `code` items instead, which start a fresh interpreter each call."
            .to_string(),
        "upstream-sync" => "Only the node that owns the upstream sync branch can use this resource.".to_string(),
        "symbols" | "diff" | "impact" | "rebase" | "preview" => format!(
            "`{segment}` describes the branch, which belongs to the node that owns this task, \
             not to the task: read {owner}/{segment}{rest} (cairn:~/{segment} from a task \
             already resolves there)."
        ),
        _ => return None,
    };
    Some(text)
}

pub fn task_home_refusal(uri: &str) -> Option<String> {
    let identity = uri.split_once('?').map_or(uri, |(identity, _)| identity);
    let path = identity.strip_prefix("cairn://")?;
    let segments: Vec<&str> = path.split('/').collect();
    let [scope, project, number, exec_seq, node, "task", task, ..] = segments.as_slice() else {
        return None;
    };
    if *scope != PROJECT_SCOPE
        || !number.parse::<i32>().is_ok_and(|value| value > 0)
        || !exec_seq.parse::<i32>().is_ok_and(|value| value > 0)
    {
        return None;
    }
    let (task_path, after) =
        fold_task_path(&segments, 6).unwrap_or_else(|| ((*task).to_string(), 7));
    let segment = segments.get(after)?;
    let rest: String = segments[after + 1..]
        .iter()
        .map(|part| format!("/{part}"))
        .collect();
    let owner = format!("cairn://{scope}/{project}/{number}/{exec_seq}/{node}");
    let task_uri = format!("{owner}{TASK_PATH_SEPARATOR}{task_path}");
    task_absent_refusal(&owner, &task_uri, segment, &rest)
}

#[cfg(test)]
mod tests;
