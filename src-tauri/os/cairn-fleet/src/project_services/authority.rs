use super::runs::{DelegatedScope, ServiceRun, ServiceRunRole, ServiceRuns};
use cairn_common::protocol::CallbackRequest;
use cairn_uri::CairnResource;
use serde_json::Value;

fn write_targets(run: &ServiceRun, payload: &Value) -> Vec<String> {
    payload
        .get("changes")
        .and_then(Value::as_array)
        .map(|changes| {
            changes
                .iter()
                .filter_map(|change| change.get("target").and_then(Value::as_str))
                .filter_map(|target| {
                    project_resource(run, target).map(|resource| resource.to_uri())
                })
                .collect()
        })
        .unwrap_or_default()
}

fn without_query(target: &str) -> &str {
    target.split(['?', '#']).next().unwrap_or(target)
}

fn is_at_or_under(target: &str, root: &str) -> bool {
    target == root
        || target
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn string_list<'a>(payload: &'a Value, key: &str) -> Vec<&'a str> {
    match payload.get(key) {
        Some(Value::String(one)) => vec![one.as_str()],
        Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

pub fn classify(
    run: &ServiceRun,
    tool: &str,
    payload: &Value,
    resolve_home: impl Fn(&str, &str) -> Option<String>,
) -> Result<(), String> {
    match &run.role {
        ServiceRunRole::Standing => classify_standing(run, tool, payload, resolve_home),
        ServiceRunRole::Delegated {
            scope: DelegatedScope::Empty { reason },
            ..
        } => Err(format!(
            "service `{}` cannot `{tool}` for this call: {reason}",
            run.service
        )),
        ServiceRunRole::Delegated {
            scope: DelegatedScope::ProjectAgent { thread },
            ..
        } => classify_delegated(run, thread.as_ref(), false, tool, payload),
        ServiceRunRole::Delegated {
            scope: DelegatedScope::Owner { thread },
            ..
        } => classify_delegated(run, Some(thread), true, tool, payload),
        ServiceRunRole::Delegated {
            scope: DelegatedScope::PageCall { thread },
            ..
        } => classify_page_call(run, thread, tool, payload),
    }
}

fn in_thread_db(resource: &CairnResource, thread: &cairn_uri::ThreadHome) -> Option<Vec<String>> {
    let (_, home, path) = cairn_uri::thread_home_path(resource)?;
    (home == *thread && path.first().map(String::as_str) == Some("db")).then(|| path[1..].to_vec())
}

fn thread_db_writable(
    resource: &CairnResource,
    thread: &cairn_uri::ThreadHome,
    mode: &str,
) -> bool {
    match in_thread_db(resource, thread).as_deref() {
        Some([]) => mode == "patch",
        Some([table, rest @ ..]) if table != "schema" && rest.len() <= 1 => {
            matches!(mode, "create" | "append" | "patch" | "replace" | "delete")
        }
        _ => false,
    }
}

const PAGE_CALL_INTERPRETERS: [&str; 6] = ["python", "py", "typescript", "ts", "javascript", "js"];

fn classify_page_call(
    run: &ServiceRun,
    thread: &cairn_uri::ThreadHome,
    tool: &str,
    payload: &Value,
) -> Result<(), String> {
    let root = format!(
        "{}/db",
        cairn_uri::build_thread_uri(&run.project_key, thread)
    );
    let refused = |what: String| {
        format!(
            "service `{}` serving a page may not {what}: a page's call reads and writes only its \
             owning thread's database ({root}) and runs code only as a verdict-only page-call batch",
            run.service
        )
    };
    match tool {
        "run" => classify_run(RunCaller::Page, payload, &refused),
        "read_batch" => {
            let paths = string_list(payload, "paths");
            if paths.is_empty() {
                return Err(refused("read without naming targets".to_string()));
            }
            for path in paths {
                let inside = project_resource(run, path)
                    .is_some_and(|resource| in_thread_db(&resource, thread).is_some());
                if !inside {
                    return Err(refused(format!("read `{path}`")));
                }
            }
            Ok(())
        }
        "write" => {
            let changes = payload
                .get("changes")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if changes.is_empty() {
                return Err(refused("write without naming targets".to_string()));
            }
            for change in &changes {
                let target = change.get("target").and_then(Value::as_str).unwrap_or("");
                let mode = change.get("mode").and_then(Value::as_str).unwrap_or("");
                let allowed = project_resource(run, target)
                    .is_some_and(|resource| thread_db_writable(&resource, thread, mode));
                if !allowed {
                    return Err(refused(format!("`{mode}` `{target}`")));
                }
            }
            Ok(())
        }
        other => Err(refused(format!("use `{other}`"))),
    }
}

fn metric_push(run: &ServiceRun, change: &Value) -> bool {
    matches!(run.owner, super::ServiceOwner::Thread { .. })
        && change.get("mode").and_then(Value::as_str) == Some("append")
        && change
            .get("target")
            .and_then(Value::as_str)
            .and_then(|target| project_resource(run, target))
            .is_some_and(|resource| matches!(resource, CairnResource::ProjectMetric { .. }))
}

fn all_metric_pushes(run: &ServiceRun, payload: &Value) -> bool {
    payload
        .get("changes")
        .and_then(Value::as_array)
        .is_some_and(|changes| {
            !changes.is_empty() && changes.iter().all(|change| metric_push(run, change))
        })
}

fn lease_change(change: &Value) -> bool {
    let Some(target) = change.get("target").and_then(Value::as_str) else {
        return false;
    };
    let Some(resource @ CairnResource::ExecutorLease { .. }) = cairn_uri::parse_uri(target) else {
        return false;
    };
    if target != resource.to_uri() {
        return false;
    }
    let payload = &change["payload"];
    match change.get("mode").and_then(Value::as_str) {
        Some("create") => match payload.get("scope") {
            Some(scope) => scope.as_str() == Some("capacity"),
            None => {
                payload.get("cores").is_some_and(|v| !v.is_null())
                    || payload.get("memoryBytes").is_some_and(|v| !v.is_null())
            }
        },
        Some("patch") => {
            matches!(
                payload["action"].as_str(),
                Some("renew" | "resize" | "release")
            ) && payload["leaseId"].as_str().is_some_and(|id| !id.is_empty())
        }
        Some("delete") => payload["leaseId"].as_str().is_some_and(|id| !id.is_empty()),
        _ => false,
    }
}

fn standing_lease_write(run: &ServiceRun, tool: &str, payload: &Value) -> bool {
    tool == "write"
        && run.lease_service_id.is_some()
        && matches!(run.owner, super::ServiceOwner::Thread { .. })
        && payload.get("js").is_none()
        && payload.get("commit_msg").is_none()
        && payload
            .get("changes")
            .and_then(Value::as_array)
            .is_some_and(|changes| !changes.is_empty() && changes.iter().all(lease_change))
}

fn classify_standing(
    run: &ServiceRun,
    tool: &str,
    payload: &Value,
    resolve_home: impl Fn(&str, &str) -> Option<String>,
) -> Result<(), String> {
    if (tool == "write" && all_metric_pushes(run, payload))
        || standing_lease_write(run, tool, payload)
    {
        return Ok(());
    }
    let home = run.home();
    let outside = |what: String| {
        format!(
            "service `{}` acting on its own account cannot do this: {what}. \
             Standing reads are limited to its home ({home}/**); other actions need a standing service allowance or delegated call authority (ctx.cairn).",
            run.service
        )
    };
    if tool != "read_batch" {
        return Err(outside(format!("`{tool}` is not a read of it")));
    }
    let paths = string_list(payload, "paths");
    if paths.is_empty() {
        return Err(outside("the read named no targets".to_string()));
    }
    for path in paths {
        // WHY: A home-relative attachment can resolve outside the service home.
        let target = without_query(path);
        let resolved = resolve_home(&home, target).unwrap_or_else(|| target.to_string());
        if !is_at_or_under(&without_query(&resolved).to_ascii_lowercase(), &home) {
            return Err(outside(format!("`{path}` is outside it")));
        }
    }
    Ok(())
}

fn project_resource(run: &ServiceRun, target: &str) -> Option<CairnResource> {
    let target = without_query(target);
    let absolute = if target == "cairn:@" {
        cairn_uri::build_project_uri(&run.project_key)
    } else if let Some(rest) = target.strip_prefix("cairn:@/") {
        format!("{}/{rest}", cairn_uri::build_project_uri(&run.project_key))
    } else {
        target.to_string()
    };
    let resource = cairn_uri::parse_uri(&absolute)?;
    (resource.project_key() == Some(run.project_key.as_str())).then_some(resource)
}

fn writable(resource: &CairnResource, mode: &str) -> bool {
    match resource {
        CairnResource::Issue { .. } | CairnResource::IssueComments { .. } => mode == "append",
        CairnResource::IssueMessages { .. }
        | CairnResource::ProjectMessages { .. }
        | CairnResource::NodeMessages { .. } => mode == "append",
        resource => {
            let messages = cairn_uri::thread_home_path(resource)
                .is_some_and(|(_, _, path)| path == ["messages"]);
            mode == "append" && messages
        }
    }
}

fn is_owner_target(target: &str) -> bool {
    let target = without_query(target);
    let parts = |prefix: &str| -> Option<Vec<String>> {
        target
            .strip_prefix(prefix)
            .map(|rest| rest.split('/').map(str::to_string).collect())
    };
    let named = |segments: &[String]| segments.iter().all(|segment| !segment.is_empty());
    match (parts("cairn://mcp/"), parts("cairn://skills/")) {
        (Some(mcp), _) => mcp.len() == 2 && named(&mcp),
        (_, Some(skill)) => skill.len() == 3 && skill[1] == "scripts" && named(&skill),
        _ => false,
    }
}

fn run_targets(payload: &Value) -> Vec<String> {
    payload
        .get("commands")
        .and_then(Value::as_array)
        .map(|commands| {
            commands
                .iter()
                .filter_map(|item| item.get("target").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn classify_delegated(
    run: &ServiceRun,
    own_thread: Option<&cairn_uri::ThreadHome>,
    owner_targets: bool,
    tool: &str,
    payload: &Value,
) -> Result<(), String> {
    let refused = |what: String| {
        format!(
            "service `{}` serving a call may not {what}: a call executes as the service \
             intersected with its caller, inside project {}",
            run.service, run.project_key
        )
    };
    match tool {
        "read_batch" => {
            let paths = string_list(payload, "paths");
            if paths.is_empty() {
                return Err(refused("read without naming targets".to_string()));
            }
            for path in paths {
                let target = without_query(path);
                let allowed = target.starts_with("https://")
                    || target.starts_with("http://")
                    || project_resource(run, target).is_some()
                    || (owner_targets
                        && ["cairn://mcp", "cairn://skills"]
                            .iter()
                            .any(|root| is_at_or_under(target, root)));
                if !allowed {
                    return Err(refused(format!("read `{path}`")));
                }
            }
            Ok(())
        }
        "write" => {
            let changes = payload
                .get("changes")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if changes.is_empty() {
                return Err(refused("write without naming targets".to_string()));
            }
            for change in &changes {
                let target = change.get("target").and_then(Value::as_str).unwrap_or("");
                let mode = change.get("mode").and_then(Value::as_str).unwrap_or("");
                let allowed = metric_push(run, change)
                    || project_resource(run, target).is_some_and(|resource| {
                        writable(&resource, mode)
                            || own_thread
                                .is_some_and(|thread| thread_db_writable(&resource, thread, mode))
                    });
                if !allowed {
                    return Err(refused(format!(
                        "`{mode}` `{target}`: a call writes only comments, messages, and the calling thread's database"
                    )));
                }
            }
            Ok(())
        }
        "run" => classify_run(
            if owner_targets {
                RunCaller::Owner
            } else {
                RunCaller::Agent
            },
            payload,
            &refused,
        ),
        other => Err(refused(format!("use `{other}`"))),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunCaller {
    Agent,
    Owner,
    Page,
}

const PAGE_RUN_KEYS: [&str; 3] = ["commands", "sequential", "stop_on_error"];
const PAGE_ITEM_KEYS: [&str; 5] = ["command", "code", "interpreter", "timeout", "description"];

fn classify_run(
    caller: RunCaller,
    payload: &Value,
    refused: &dyn Fn(String) -> String,
) -> Result<(), String> {
    let present = |value: &Value, key: &str| value.get(key).is_some_and(|value| !value.is_null());
    if present(payload, "commit_msg") || present(payload, "commitMsg") {
        return Err(refused(
            "commit: a service's run batches are verdict-only".to_string(),
        ));
    }
    if caller == RunCaller::Page {
        if let Some(fields) = payload.as_object() {
            for (key, value) in fields {
                if !value.is_null() && !PAGE_RUN_KEYS.contains(&key.as_str()) {
                    return Err(refused(format!(
                        "run a batch with `{key}`: where a page's batch runs, and against what, \
                         is the page-call placement rule's to decide"
                    )));
                }
            }
        }
    }
    let commands = payload
        .get("commands")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for item in &commands {
        for key in ["repl", "waitFor", "wait_for"] {
            if present(item, key) {
                return Err(refused(format!(
                    "run an item with `{key}`: only `command`, `code`, and the owning \
                     thread's tool targets run for a call"
                )));
            }
        }
        if let Some(target) = item.get("target").and_then(Value::as_str) {
            if caller != RunCaller::Owner {
                return Err(refused(format!(
                    "run `{target}`: only `command` and `code` items run for a call that \
                     is not the owning thread's own"
                )));
            }
            if !is_owner_target(target) {
                return Err(refused(format!(
                    "run `{target}`: a call may invoke an MCP tool \
                     (cairn://mcp/<server>/<tool>, a machine service's on the machine its \
                     batch's executor names) or a skill script \
                     (cairn://skills/<id>/scripts/<name>), and nothing else"
                )));
            }
        }
        if caller == RunCaller::Page {
            classify_page_item(item, refused)?;
        }
    }
    Ok(())
}

fn classify_page_item(item: &Value, refused: &dyn Fn(String) -> String) -> Result<(), String> {
    let Some(fields) = item.as_object() else {
        return Err(refused("run an item that is not an object".to_string()));
    };
    for (key, value) in fields {
        if !value.is_null() && !PAGE_ITEM_KEYS.contains(&key.as_str()) {
            return Err(refused(format!(
                "run an item with `{key}`: a page's batch runs only `command` and `code` items"
            )));
        }
    }
    let has = |key: &str| fields.get(key).is_some_and(|value| !value.is_null());
    if !has("command") && !has("code") {
        return Err(refused(
            "run an item with neither `command` nor `code`".to_string(),
        ));
    }
    if has("code") {
        let interpreter = fields
            .get("interpreter")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if !PAGE_CALL_INTERPRETERS.contains(&interpreter.as_str()) {
            return Err(refused(format!(
                "run `{interpreter}` code: a page's batch runs python, typescript, or javascript"
            )));
        }
    }
    Ok(())
}

pub enum AuthorityEvent<'a> {
    Target(&'a str),
    Refused { tool: &'a str, reason: &'a str },
}

#[async_trait::async_trait]
pub trait ServiceAuthorityHost: Sync {
    async fn run_belongs_to_service(&self, run_id: &str) -> Result<bool, String>;
    async fn record_authority_event(&self, run: &ServiceRun, event: AuthorityEvent<'_>);
}

pub async fn refuse(
    host: &impl ServiceAuthorityHost,
    runs: &ServiceRuns,
    request: &CallbackRequest,
    resolve_home: impl Fn(&str, &str) -> Option<String>,
) -> Option<String> {
    if let Some(run) = runs.for_request(request) {
        let classification = if standing_lease_write(&run, &request.tool, &request.payload)
            && !matches!(&request.origin,
                Some(cairn_common::protocol::DispatchOrigin::StandingService { run_id, generation })
                if request.run_id.as_ref() == Some(run_id) && run.generation == *generation)
        {
            Err("only a verified standing service relay can mutate an executor lease".to_string())
        } else {
            classify(&run, &request.tool, &request.payload, resolve_home)
        };
        match classification {
            Ok(()) => {
                if request.tool == "write" {
                    let run_id = request.run_id.as_deref().unwrap_or_default();
                    runs.note_writes(run_id, write_targets(&run, &request.payload));
                }
                if request.tool == "run" {
                    for target in run_targets(&request.payload) {
                        host.record_authority_event(&run, AuthorityEvent::Target(&target))
                            .await;
                    }
                }
                return None;
            }
            Err(refusal) => {
                host.record_authority_event(
                    &run,
                    AuthorityEvent::Refused {
                        tool: &request.tool,
                        reason: &refusal,
                    },
                )
                .await;
                return Some(refusal);
            }
        }
    }
    // WHY: A released service run must not inherit ordinary callback authority.
    let run_id = request.run_id.as_deref().filter(|run| !run.is_empty())?;
    if runs.known_ordinary(run_id) {
        return None;
    }
    match host.run_belongs_to_service(run_id).await {
        Ok(false) => {
            runs.remember_ordinary(run_id);
            None
        }
        Ok(true) => Some(format!(
            "run {run_id} belongs to a project service and is no longer live; a service's \
             requests are served only while its supervisor holds the run"
        )),
        Err(error) => Some(format!(
            "run {run_id} could not be confirmed as an ordinary run ({error}); refused"
        )),
    }
}

#[cfg(test)]
mod child_thread_write_tests {
    use super::*;

    #[test]
    fn a_child_threads_messages_are_writable_as_a_top_level_threads_are() {
        for thread in [
            "cairn://p/cairn/execution",
            "cairn://p/cairn/execution/latency",
        ] {
            let resource =
                |suffix: &str| cairn_uri::parse_uri(&format!("{thread}/{suffix}")).unwrap();
            assert!(writable(&resource("messages"), "append"), "{thread}");
            assert!(!writable(&resource("messages"), "patch"), "{thread}");
            assert!(!writable(&resource("chat"), "append"), "{thread}");
        }
    }
}
