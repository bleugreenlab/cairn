//! Run-relative addressing: joining a `cairn:~` or `cairn:@` shorthand onto the
//! home URI it is relative to.

use crate::mcp::types::McpCallbackRequest;

/// The part of a `cairn:~` shorthand that hangs beneath the run's home, or
/// `None` when the URI is not home-relative at all. `cairn:~` itself yields an
/// empty suffix — the home resource, not something under it.
pub fn home_relative_suffix(uri: &str) -> Option<&str> {
    uri.strip_prefix("cairn:~/")
        .or_else(|| (uri == "cairn:~").then_some(""))
}

/// The part of a `cairn:@` shorthand that hangs beneath the run's project.
/// Both the documented slash form and the forgiving slashless form are accepted.
pub fn project_relative_suffix(uri: &str) -> Option<&str> {
    let suffix = uri.strip_prefix("cairn:@")?;
    Some(suffix.strip_prefix('/').unwrap_or(suffix))
}

/// Join a home-relative URI onto a home URI that has ALREADY been resolved.
///
/// The pure half of [`resolve_home_relative_resource_uri`]: everything after the
/// database lookup. A caller that resolves the home once for a whole batch — and
/// may have to move it, as the write handler does when the batch renames the
/// run's own thread — needs the join without the lookup.
pub fn resolve_home_relative_against(home_uri: &str, uri: &str) -> Option<String> {
    if let Some(suffix) = home_relative_suffix(uri) {
        // The runner queue is project-addressed, not owned by a node or task.
        if suffix == "queue" || suffix.starts_with("queue?") {
            let project_uri = project_uri_from_home(home_uri)?;
            return Some(format!("{project_uri}/{suffix}"));
        }
        return Some(if suffix.is_empty() {
            home_uri.to_string()
        } else {
            resolve_home_suffix(home_uri, suffix)
        });
    }

    let suffix = project_relative_suffix(uri)?;
    let project_uri = project_uri_from_home(home_uri)?;
    Some(if suffix.is_empty() {
        project_uri.to_string()
    } else if suffix.starts_with('?') {
        format!("{project_uri}{suffix}")
    } else {
        format!("{project_uri}/{suffix}")
    })
}

pub fn project_uri_from_home(home_uri: &str) -> Option<&str> {
    let rest = home_uri.strip_prefix("cairn://p/")?;
    let project_len = rest.find('/').unwrap_or(rest.len());
    Some(&home_uri[.."cairn://p/".len() + project_len])
}

pub async fn resolve_home_relative_resource_uri(
    dbs: &crate::db::DbState,
    request: &McpCallbackRequest,
    uri: &str,
) -> Result<String, String> {
    if home_relative_suffix(uri).is_none() && project_relative_suffix(uri).is_none() {
        return Ok(uri.to_string());
    }

    // Route the run lookup across every open database so deictic targets resolve
    // from the live job row in whichever DB the run lives (CAIRN-2132).
    let home_uri = crate::mcp::handlers::run_context::deictic_home_uri(dbs, request).await?;
    Ok(resolve_home_relative_against(&home_uri, uri)
        .expect("a deictic URI resolves from a canonical home URI"))
}

/// Home-relative suffixes that a delegated task resolves against its OWNING
/// NODE rather than itself.
///
/// Both are properties of the branch, not of the agent reading them: a task edits
/// its owning node's worktree, so the workspace diff is the node's, and a
/// conflict resolution session belongs to the branch the node owns. A task has
/// neither of its own, and leaving these task-scoped would produce a URI that
/// names nothing.
pub const BRANCH_SCOPED_HOME_SUFFIXES: &[&str] = &["diff", "rebase"];

/// Home-relative suffixes that belong to the CONVERSATION a home sits in rather
/// than to the home itself.
///
/// An attachment is anchored where the chat lives — an issue, a thread, or the
/// project — so `cairn:~/attachments` must name that anchor. Appending the
/// suffix to the node URI the generic rule produces would build a node-scoped
/// address that names nothing, which is a worse failure than an error because it
/// reads as an empty collection.
pub const SCOPE_ANCHORED_HOME_SUFFIXES: &[&str] = &["attachments"];

/// The conversation anchor a home sits in, derived from the home URI's own text.
///
/// No database lookup is needed because the three home shapes are already
/// distinguishable by their segment after the project key: a positive integer is
/// an issue, a valid thread name is a thread, and nothing at all is the project.
/// Taking a PREFIX rather than stripping a suffix is what makes a task home
/// (`.../{node}/task/{name}`) work without a case of its own.
pub fn scope_anchor_of(home_uri: &str) -> Option<&str> {
    let project_uri = project_uri_from_home(home_uri)?;
    let rest = home_uri[project_uri.len()..].trim_start_matches('/');
    let Some(segment) = rest.split('/').next().filter(|s| !s.is_empty()) else {
        return Some(project_uri);
    };
    if segment.parse::<i32>().is_ok_and(|number| number > 0)
        || cairn_uri::thread_name::validate_thread_name(segment).is_ok()
    {
        return Some(&home_uri[..project_uri.len() + 1 + segment.len()]);
    }
    Some(project_uri)
}

pub fn resolve_home_suffix(home_uri: &str, suffix: &str) -> String {
    let matches_suffix = |names: &[&str]| {
        names
            .iter()
            .any(|name| suffix == *name || suffix.starts_with(&format!("{name}?")))
            || names
                .iter()
                .any(|name| suffix.starts_with(&format!("{name}/")))
    };
    if matches_suffix(SCOPE_ANCHORED_HOME_SUFFIXES) {
        if let Some(anchor) = scope_anchor_of(home_uri) {
            return format!("{anchor}/{suffix}");
        }
    }
    // Project only these capabilities upward; every other home-relative resource
    // remains task-owned.
    let branch_scoped = BRANCH_SCOPED_HOME_SUFFIXES
        .iter()
        .any(|name| suffix == *name || suffix.starts_with(&format!("{name}?")));
    if branch_scoped {
        // The first `/task/` is where the owning node ends, however deep the
        // task path beneath it runs.
        if let Some((node_uri, task_path)) = home_uri.split_once(cairn_uri::TASK_PATH_SEPARATOR) {
            if !task_path.is_empty() {
                return format!("{node_uri}/{suffix}");
            }
        }
    }
    format!("{}/{}", home_uri.trim_end_matches('/'), suffix)
}

/// Whether a target is written using either run-relative shorthand.
pub fn is_home_relative_target(target: &str) -> bool {
    crate::resource_support::home::home_relative_suffix(target).is_some()
        || crate::resource_support::home::project_relative_suffix(target).is_some()
}

/// Join a home-relative change target onto an already-resolved home URI,
/// returning `None` for a target that is not home-relative.
///
/// The write handler resolves its home once per batch and may have to move it
/// mid-batch, so it needs the join without paying for — or being pinned to — the
/// database lookup [`target_resource_for_request`] performs per item.
pub fn resolve_change_target_against_home(home_uri: &str, target: &str) -> Option<String> {
    crate::resource_support::home::resolve_home_relative_against(home_uri, target)
}
