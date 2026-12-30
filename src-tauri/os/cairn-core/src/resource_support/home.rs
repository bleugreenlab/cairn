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

pub const BRANCH_SCOPED_HOME_SUFFIXES: &[&str] =
    &["diff", "impact", "rebase", "symbols", "preview"];

pub const OWNER_SCOPED_HOME_SUFFIXES: &[&str] = &["buckets", "tools", "scratch"];

pub const SCOPE_ANCHORED_HOME_SUFFIXES: &[&str] = &["attachments"];

pub fn scope_anchor_of(home_uri: &str) -> Option<String> {
    let project_uri = project_uri_from_home(home_uri)?;
    if let Some((project, home, _)) = cairn_uri::parse_uri(home_uri)
        .as_ref()
        .and_then(cairn_uri::thread_home_path)
    {
        return Some(cairn_uri::build_thread_uri(&project, &home));
    }
    let rest = home_uri[project_uri.len()..].trim_start_matches('/');
    let Some(segment) = rest.split('/').next().filter(|s| !s.is_empty()) else {
        return Some(project_uri.to_string());
    };
    if segment.parse::<i32>().is_ok_and(|number| number > 0) {
        return Some(format!("{project_uri}/{segment}"));
    }
    Some(project_uri.to_string())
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

#[cfg(test)]
mod tests {
    use super::resolve_home_relative_against;
    use cairn_uri::{delegate_thread_descendant, parse_uri, ResourceKind};

    #[test]
    fn scoped_tools_resolve_against_the_task_owner() {
        for (owner, collection, item) in [
            (
                "cairn://p/cairn/t/harness",
                ResourceKind::ThreadTools,
                ResourceKind::ThreadTool,
            ),
            (
                "cairn://p/cairn/t/harness/refusals",
                ResourceKind::ThreadTools,
                ResourceKind::ThreadTool,
            ),
            (
                "cairn://p/cairn/42/1/builder",
                ResourceKind::NodeTools,
                ResourceKind::NodeTool,
            ),
        ] {
            for home in [owner.to_string(), format!("{owner}/task/probe/task/inner")] {
                for (suffix, kind) in [("tools", collection), ("tools/probe", item)] {
                    let resolved =
                        resolve_home_relative_against(&home, &format!("cairn:~/{suffix}")).unwrap();
                    assert_eq!(resolved, format!("{owner}/{suffix}"));
                    let resource =
                        delegate_thread_descendant(parse_uri(&resolved).unwrap()).unwrap();
                    assert_eq!(resource.kind(), kind);
                }
            }
        }
    }

    #[test]
    fn attachments_resolve_to_the_scope_that_owns_the_home() {
        for (home, scope) in [
            ("cairn://p/cairn/t/harness", "cairn://p/cairn/t/harness"),
            (
                "cairn://p/cairn/t/harness/refusals/task/probe",
                "cairn://p/cairn/t/harness/refusals",
            ),
            (
                "cairn://p/cairn/t/harness/refusals",
                "cairn://p/cairn/t/harness/refusals",
            ),
            ("cairn://p/cairn/t/issues", "cairn://p/cairn/t/issues"),
            ("cairn://p/cairn/42/1/builder", "cairn://p/cairn/42"),
            ("cairn://p/cairn", "cairn://p/cairn"),
        ] {
            assert_eq!(
                resolve_home_relative_against(home, "cairn:~/attachments/3"),
                Some(format!("{scope}/attachments/3")),
                "{home}"
            );
        }
    }

    #[test]
    fn a_tasks_scratch_resolves_to_its_owner() {
        for owner in [
            "cairn://p/cairn/42/1/builder",
            "cairn://p/cairn/t/harness",
            "cairn://p/cairn/t/harness/child-x",
        ] {
            let home = format!("{owner}/task/probe/task/inner");
            for suffix in ["scratch", "scratch?limit=5", "scratch/logs/run%201.txt"] {
                assert_eq!(
                    resolve_home_relative_against(&home, &format!("cairn:~/{suffix}")),
                    Some(format!("{owner}/{suffix}"))
                );
            }
        }
    }

    #[test]
    fn a_tasks_impact_resolves_to_its_owning_node() {
        for home in [
            "cairn://p/cairn/42/1/builder",
            "cairn://p/cairn/42/1/builder/task/probe",
            "cairn://p/cairn/42/1/builder/task/probe/task/inner",
        ] {
            let resolved = resolve_home_relative_against(home, "cairn:~/impact?limit=5").unwrap();
            assert_eq!(resolved, "cairn://p/cairn/42/1/builder/impact?limit=5");
            assert_eq!(
                parse_uri("cairn://p/cairn/42/1/builder/impact")
                    .unwrap()
                    .kind(),
                ResourceKind::NodeImpact
            );
        }
    }
}
