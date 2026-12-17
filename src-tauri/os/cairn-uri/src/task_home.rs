//! What a sub-agent task's home answers for the node sub-resources it has no
//! form of.
//!
//! `cairn:~/<segment>` resolves against the caller's home, and a task's home is
//! `…/{node}/task/{name}`. Most node sub-resources have a task form (todos,
//! tasks, questions, terminals, checks, batches, …), so the same shorthand
//! works from either home. The ones below do not, each for a reason, and an
//! address naming one under a task is refused here with that reason and what to
//! do instead, never as a garbled address. Pure path matching, like the parser:
//! the same answer for a node's task and for a thread's task.
//!
//! The coverage test in `cairn-core` (`every_node_sub_resource_answers_from_a_task_home`)
//! resolves every node sub-resource from a task home and fails unless it parses
//! or is refused here, so a node collection added without a task form must be
//! answered for in one place or the other.

use crate::types::{fold_task_path, PROJECT_SCOPE, TASK_PATH_SEPARATOR};

/// The node sub-resources a sub-agent task deliberately has no form of.
pub const TASK_ABSENT_SEGMENTS: &[&str] = &[
    "wakes", "calls", "progress", "eras", "pages", "repl", "symbols", "diff", "rebase", "preview",
];

/// Why a task has no `segment`, and what to do instead. `owner` is the node or
/// thread the task works for, `task` the task's own URI, and `rest` whatever
/// followed the segment (`/build_widget` under `symbols`), carried onto the
/// owner's address where the owner answers for it.
///
/// `None` for a segment a task does have.
pub fn task_absent_refusal(owner: &str, task: &str, segment: &str, rest: &str) -> Option<String> {
    let text = match segment {
        // A task's turn ends by returning to the node that delegated it: the
        // return-followup protocol re-prompts a task that ends a turn without
        // returning and then abandons it, and only its own live delegated
        // children hold that off. A wake armed for later would therefore never
        // resume it.
        "wakes" => format!(
            "A sub-agent task has no wakes of its own: its turn ends by returning to its parent, \
             so nothing can resume it later. Wait inside your turn with run waitFor instead \
             (a duration, a terminal's output or exit, or a check request settling), or return \
             and let the node that owns you subscribe at {owner}/wakes."
        ),
        "calls" => format!(
            "A sub-agent task has no calls of its own: agent calls are spawned and owned by a \
             node. Delegate from here with cairn:~/tasks, or return and let the node that owns \
             you spawn the call at {owner}/calls."
        ),
        "progress" => format!(
            "Workflow progress belongs to the workflow node, not to a sub-agent task: read it at \
             {owner}/progress."
        ),
        "eras" => format!(
            "Eras summarize a thread session's compacted history, and a sub-agent task has none. \
             Your own transcript is at {task}/chat."
        ),
        "pages" => format!(
            "Pages belong to a thread or, as drafts, to an issue node; a sub-agent task owns none. \
             The ones you can reach are at {owner}/pages{rest}."
        ),
        "repl" => "A sub-agent task cannot open a REPL session of its own yet (cairn/8478). Run \
             inline `code` items instead, which start a fresh interpreter each call."
            .to_string(),
        // Properties of the branch, which the node owns and the task edits;
        // `cairn:~/<segment>` from a task already resolves to the node.
        "symbols" | "diff" | "rebase" | "preview" => format!(
            "`{segment}` describes the branch, which belongs to the node that owns this task, \
             not to the task: read {owner}/{segment}{rest} (cairn:~/{segment} from a task \
             already resolves there)."
        ),
        _ => return None,
    };
    Some(text)
}

/// The refusal for a node-family task address (`cairn://p/{project}/{number}/
/// {exec}/{node}/task/{name}/{segment}…`, nested task paths included) whose
/// segment a task has no form of. `None` for any other address.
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
