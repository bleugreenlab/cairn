use crate::callback::types::McpCallbackRequest;

pub use cairn_uri::{home_relative_suffix, project_relative_suffix};

pub fn resolve_home_relative_against(home_uri: &str, uri: &str) -> Option<String> {
    if let Some(suffix) = home_relative_suffix(uri) {
        if suffix == "queue" || suffix.starts_with("queue?") {
            let project_uri = project_uri_from_home(home_uri)?;
            return Some(format!("{project_uri}/{suffix}"));
        }
        return Some(if suffix.is_empty() || suffix.starts_with('?') {
            format!("{home_uri}{suffix}")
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
    dbs: &cairn_core_base::db::DbState,
    request: &McpCallbackRequest,
    uri: &str,
) -> Result<String, String> {
    if home_relative_suffix(uri).is_none() && project_relative_suffix(uri).is_none() {
        return Ok(uri.to_string());
    }

    let home_uri = cairn_core_base::run_context::deictic_home_uri(dbs, request).await?;
    Ok(resolve_home_relative_against(&home_uri, uri)
        .expect("a deictic URI resolves from a canonical home URI"))
}

pub const BRANCH_SCOPED_HOME_SUFFIXES: &[&str] = &["diff", "rebase", "symbols", "preview"];

pub const OWNER_SCOPED_HOME_SUFFIXES: &[&str] = &["buckets"];

pub const SCOPE_ANCHORED_HOME_SUFFIXES: &[&str] = &["attachments"];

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
    if matches_suffix(BRANCH_SCOPED_HOME_SUFFIXES) || matches_suffix(OWNER_SCOPED_HOME_SUFFIXES) {
        if let Some((node_uri, task_path)) = home_uri.split_once(cairn_uri::TASK_PATH_SEPARATOR) {
            if !task_path.is_empty() {
                return format!("{node_uri}/{suffix}");
            }
        }
    }
    format!("{}/{}", home_uri.trim_end_matches('/'), suffix)
}

pub fn is_home_relative_target(target: &str) -> bool {
    crate::resource_support::home::home_relative_suffix(target).is_some()
        || crate::resource_support::home::project_relative_suffix(target).is_some()
}

pub fn resolve_change_target_against_home(home_uri: &str, target: &str) -> Option<String> {
    crate::resource_support::home::resolve_home_relative_against(home_uri, target)
}
