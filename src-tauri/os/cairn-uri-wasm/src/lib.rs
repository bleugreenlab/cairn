use cairn_uri::ThreadHome;

use cairn_uri::{delegate_thread_descendant, parse_uri, CairnResource, LabelContext};
use wasm_bindgen::prelude::*;

pub fn resolve(uri: &str) -> Option<CairnResource> {
    delegate_thread_descendant(parse_uri(uri)?).ok()
}

#[wasm_bindgen]
pub fn parse(uri: &str) -> Option<String> {
    resolve(uri)
        .map(|resource| serde_json::to_string(&resource).expect("a resource always serializes"))
}

pub fn label_with(uri: &str, ctx_json: Option<&str>) -> Result<Option<String>, String> {
    let ctx: LabelContext = match ctx_json {
        Some(json) => serde_json::from_str(json).map_err(|error| error.to_string())?,
        None => LabelContext::default(),
    };
    Ok(resolve(uri).map(|resource| resource.label(&ctx)))
}

#[wasm_bindgen]
pub fn label(uri: &str, ctx_json: Option<String>) -> Result<Option<String>, JsError> {
    label_with(uri, ctx_json.as_deref()).map_err(|error| JsError::new(&error))
}

#[wasm_bindgen]
pub fn surface(uri: &str) -> Option<String> {
    resolve(uri).map(|resource| {
        serde_json::to_string(&resource.surface()).expect("a surface always serializes")
    })
}

#[wasm_bindgen]
pub fn canonical(uri: &str) -> Option<String> {
    resolve(uri).map(|resource| resource.to_uri())
}

#[wasm_bindgen(js_name = threadHome)]
pub fn thread_home(uri: &str) -> Option<String> {
    let home = cairn_uri::owning_thread_home(&resolve(uri)?)?;
    Some(serde_json::to_string(&home).expect("a home always serializes"))
}

#[wasm_bindgen]
pub fn home(uri: &str) -> Option<String> {
    cairn_uri::owning_home(uri)
}

#[wasm_bindgen(js_name = parseQuery)]
pub fn parse_query(query: &str, keys_json: &str) -> Result<String, JsError> {
    parse_query_with(query, keys_json).map_err(|error| JsError::new(&error))
}

pub fn parse_query_with(query: &str, keys_json: &str) -> Result<String, String> {
    let keys: Vec<String> = serde_json::from_str(keys_json).map_err(|error| error.to_string())?;
    let params =
        cairn_uri::query::parse_query_params(query, |key| keys.iter().any(|known| known == key))?;
    serde_json::to_string(&params).map_err(|error| error.to_string())
}

#[wasm_bindgen(js_name = buildUri)]
pub fn build_uri(operation: &str, args: &str) -> Option<String> {
    use cairn_uri::canonical_project;

    let resource = match operation {
        "project" => CairnResource::Project {
            project: canonical_project(serde_json::from_str::<(&str,)>(args).ok()?.0),
        },
        "issue" => {
            let (project, number): (&str, i32) = serde_json::from_str(args).ok()?;
            CairnResource::Issue {
                project: canonical_project(project),
                number,
            }
        }
        "project-metric" => {
            let (project, name): (&str, String) = serde_json::from_str(args).ok()?;
            CairnResource::ProjectMetric {
                project: canonical_project(project),
                name,
            }
        }
        "node" => {
            let (project, number, exec_seq, node_id): (&str, i32, i32, String) =
                serde_json::from_str(args).ok()?;
            CairnResource::Node {
                project: canonical_project(project),
                number,
                exec_seq,
                node_id,
            }
        }
        "thread" => {
            let (project, home): (&str, ThreadHome) = serde_json::from_str(args).ok()?;
            return checked_thread_uri(project, &home);
        }
        "project-home"
        | "project-threads"
        | "project-pages"
        | "project-posts"
        | "project-tenets"
        | "project-settings"
        | "project-metrics"
        | "project-roadmaps"
        | "project-linear-channel"
        | "project-vcs-log"
        | "project-preferences" => {
            let (project,): (String,) = serde_json::from_str(args).ok()?;
            let project = canonical_project(project);
            match operation {
                "project-home" => CairnResource::ProjectHome { project },
                "project-threads" => CairnResource::ProjectThreads { project },
                "project-pages" => CairnResource::ProjectPages { project },
                "project-posts" => CairnResource::ProjectPosts { project },
                "project-tenets" => CairnResource::ProjectTenets { project },
                "project-settings" => CairnResource::ProjectSettings { project },
                "project-preferences" => CairnResource::ProjectPreferences { project },
                "project-metrics" => CairnResource::ProjectMetrics { project },
                "project-roadmaps" => CairnResource::ProjectRoadmaps { project },
                "project-linear-channel" => CairnResource::ProjectLinearChannel { project },
                "project-vcs-log" => CairnResource::ProjectVcsLog { project },
                _ => unreachable!(),
            }
        }
        "rebuild" | "request" | "pack" | "addon" | "executor" | "executor-lease" | "mcp-server" => {
            let (id,): (String,) = serde_json::from_str(args).ok()?;
            match operation {
                "rebuild" => CairnResource::Rebuild { id },
                "request" => CairnResource::Request { id },
                "pack" => CairnResource::Pack { pack_id: id },
                "addon" => CairnResource::Addon { addon_id: id },
                "executor" => CairnResource::Executor {
                    name: cairn_uri::normalize_executor_name(&id)?,
                },
                "executor-lease" => CairnResource::ExecutorLease {
                    name: cairn_uri::normalize_executor_name(&id)?,
                },
                "mcp-server" => CairnResource::Mcp {
                    server: Some(id),
                    resource: None,
                },
                _ => unreachable!(),
            }
        }
        "project-terminal" | "project-browser" | "project-addon" | "project-roadmap" => {
            let (project, slug): (String, String) = serde_json::from_str(args).ok()?;
            let project = canonical_project(project);
            match operation {
                "project-terminal" => CairnResource::ProjectTerminal { project, slug },
                "project-browser" => CairnResource::ProjectBrowser { project, slug },
                "project-roadmap" => CairnResource::ProjectRoadmap { project, slug },
                "project-addon" => CairnResource::ProjectAddon {
                    project,
                    addon_id: slug,
                },
                _ => unreachable!(),
            }
        }
        "post" | "workspace-event" => {
            let (id,): (i64,) = serde_json::from_str(args).ok()?;
            if operation == "post" {
                CairnResource::Post { id }
            } else {
                CairnResource::WorkspaceEvent { id }
            }
        }
        "project-event" => {
            let (project, id): (String, i64) = serde_json::from_str(args).ok()?;
            CairnResource::ProjectEvent {
                project: canonical_project(project),
                id,
            }
        }
        "pack-item" => {
            let (pack_id, kind, name): (String, String, String) =
                serde_json::from_str(args).ok()?;
            CairnResource::PackItem {
                pack_id,
                item_kind: cairn_uri::LibraryKind::parse(&kind)?,
                name,
            }
        }
        "settings-section" => {
            let (section,): (cairn_uri::SettingsSection,) = serde_json::from_str(args).ok()?;
            CairnResource::SettingsSection { section }
        }
        "project-settings-section" => {
            let (project, section): (String, String) = serde_json::from_str(args).ok()?;
            CairnResource::ProjectSettingsSection {
                project: canonical_project(project),
                section: cairn_uri::SettingsSection::parse_project(&section)?,
            }
        }
        "library" => {
            let (kind, project, name): (String, Option<String>, Option<String>) =
                serde_json::from_str(args).ok()?;
            let project = project.map(canonical_project);
            if kind == "action" {
                match (project, name) {
                    (None, None) => CairnResource::Actions,
                    (None, Some(action_id)) => CairnResource::Action { action_id },
                    (Some(project), None) => CairnResource::ProjectActions { project },
                    (Some(project), Some(action_id)) => {
                        CairnResource::ProjectAction { project, action_id }
                    }
                }
            } else {
                library_resource(cairn_uri::LibraryKind::parse(&kind)?, project, name)
            }
        }
        "thread-path" => {
            let (project, path): (String, String) = serde_json::from_str(args).ok()?;
            return checked_thread_uri(&project, &ThreadHome::parse_path(&path).ok()?);
        }
        "project-shorthand" => {
            let (value,): (String,) = serde_json::from_str(args).ok()?;
            let (project, suffix) = value.split_once('/')?;
            return cairn_uri::anchor_address(&format!("cairn:@/{suffix}"), None, Some(project));
        }
        "task" | "family-chat" | "family-artifact" | "family-terminal" | "node-diff"
        | "node-browser" | "thread-tenets" | "thread-page" => family_resource(operation, args)?,
        "chat-event" => chat_event_resource(args)?,
        "terminal-output" => {
            let (terminal,): (String,) = serde_json::from_str(args).ok()?;
            CairnResource::ExecutionOutput {
                owner: cairn_uri::OutputOwner::for_terminal(&resolve(&terminal)?)?,
            }
        }
        _ => return None,
    };
    let uri = resource.to_uri();
    (resolve(&uri)? == resource).then_some(uri)
}

fn checked_thread_uri(project: &str, home: &ThreadHome) -> Option<String> {
    let uri = cairn_uri::build_thread_uri(project, home);
    let (resolved_project, resolved_home) = cairn_uri::thread_root(&resolve(&uri)?)?;
    (resolved_project == cairn_uri::canonical_project(project) && &resolved_home == home)
        .then_some(uri)
}

#[wasm_bindgen(js_name = legacyIssueDraftProject)]
pub fn legacy_issue_draft_project(uri: &str) -> Option<String> {
    let path = uri.split_once('?').map_or(uri, |(path, _)| path);
    let CairnResource::Project { project } = resolve(path.strip_suffix("/0")?)? else {
        return None;
    };
    Some(project)
}

fn library_resource(
    kind: cairn_uri::LibraryKind,
    project: Option<String>,
    name: Option<String>,
) -> CairnResource {
    use cairn_uri::LibraryKind;

    match (kind, project, name) {
        (LibraryKind::Agent, None, None) => CairnResource::Agents,
        (LibraryKind::Agent, None, Some(name)) => CairnResource::Agent { agent_id: name },
        (LibraryKind::Agent, Some(project), None) => CairnResource::ProjectAgents { project },
        (LibraryKind::Agent, Some(project), Some(name)) => CairnResource::ProjectAgent {
            project,
            agent_id: name,
        },
        (LibraryKind::Addon, None, None) => CairnResource::Addons,
        (LibraryKind::Addon, None, Some(name)) => CairnResource::Addon { addon_id: name },
        (LibraryKind::Addon, Some(project), None) => CairnResource::ProjectAddons { project },
        (LibraryKind::Addon, Some(project), Some(name)) => CairnResource::ProjectAddon {
            project,
            addon_id: name,
        },
        (LibraryKind::Workflow, None, None) => CairnResource::Workflows,
        (LibraryKind::Workflow, None, Some(name)) => CairnResource::Workflow { workflow_id: name },
        (LibraryKind::Workflow, Some(project), None) => CairnResource::ProjectWorkflows { project },
        (LibraryKind::Workflow, Some(project), Some(name)) => CairnResource::ProjectWorkflow {
            project,
            workflow_id: name,
        },
        (LibraryKind::Response, None, None) => CairnResource::Responses,
        (LibraryKind::Response, None, Some(name)) => CairnResource::Response { response_id: name },
        (LibraryKind::Response, Some(project), None) => CairnResource::ProjectResponses { project },
        (LibraryKind::Response, Some(project), Some(name)) => CairnResource::ProjectResponse {
            project,
            response_id: name,
        },
        (LibraryKind::Route, None, None) => CairnResource::Routes,
        (LibraryKind::Route, None, Some(name)) => CairnResource::Route { route_id: name },
        (LibraryKind::Route, Some(project), None) => CairnResource::ProjectRoutes { project },
        (LibraryKind::Route, Some(project), Some(name)) => CairnResource::ProjectRoute {
            project,
            route_id: name,
        },
        (LibraryKind::Skill, None, None) => CairnResource::Skills,
        (LibraryKind::Skill, None, Some(name)) => CairnResource::Skill {
            skill_id: name,
            path: Vec::new(),
        },
        (LibraryKind::Skill, Some(project), None) => CairnResource::ProjectSkills { project },
        (LibraryKind::Skill, Some(project), Some(name)) => CairnResource::ProjectSkill {
            project,
            skill_id: name,
            path: Vec::new(),
        },
    }
}

#[wasm_bindgen(js_name = anchorAddress)]
pub fn anchor_address(uri: &str, home: Option<String>, project: Option<String>) -> Option<String> {
    cairn_uri::anchor_address(uri, home.as_deref(), project.as_deref())
}

fn family_resource(operation: &str, args: &str) -> Option<CairnResource> {
    let (family, name) = match operation {
        "family-chat" | "node-diff" | "thread-tenets" => {
            let (family,): (String,) = serde_json::from_str(args).ok()?;
            (family, None)
        }
        _ => serde_json::from_str::<(String, Option<String>)>(args).ok()?,
    };
    let (project, number, exec_seq, node_id, task_name) = match resolve(&family)? {
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => (project, number, exec_seq, node_id, None),
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => (project, number, exec_seq, node_id, Some(task_name)),
        other => {
            let (project, home) = cairn_uri::thread_root(&other)?;
            (project, 0, 0, home.session_coordinate(), None)
        }
    };
    Some(match (operation, task_name) {
        ("task", current) => {
            let slug = name?;
            let task_name = current.map_or_else(
                || slug.clone(),
                |parent| cairn_uri::join_task_path(&parent, &slug),
            );
            CairnResource::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            }
        }
        ("family-chat", None) => CairnResource::NodeChat {
            project,
            number,
            exec_seq,
            node_id,
        },
        ("family-chat", Some(task_name)) => CairnResource::TaskChat {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        },
        ("family-artifact", None) => {
            if let Some(page) = name.as_deref().and_then(|name| name.strip_prefix("pages/")) {
                CairnResource::NodePage {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    name: page.to_owned(),
                }
            } else {
                CairnResource::NodeArtifact {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    name: name.filter(|name| name != "artifact"),
                }
            }
        }
        ("family-artifact", Some(task_name)) => CairnResource::TaskArtifact {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            name: name.filter(|name| name != "artifact"),
        },
        ("family-terminal", None) => CairnResource::NodeTerminal {
            project,
            number,
            exec_seq,
            node_id,
            slug: name?,
        },
        ("family-terminal", Some(task_name)) => CairnResource::TaskTerminal {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            slug: name?,
        },
        ("node-diff", None) if number != 0 => CairnResource::NodeDiff {
            project,
            number,
            exec_seq,
            node_id,
        },
        ("node-browser", None) => CairnResource::NodeBrowser {
            project,
            number,
            exec_seq,
            node_id,
            slug: name?,
        },
        ("thread-tenets", None) if number == 0 => CairnResource::NodeArtifact {
            project,
            number,
            exec_seq,
            node_id,
            name: Some("tenets".into()),
        },
        ("thread-page", None) if number == 0 => CairnResource::NodePage {
            project,
            number,
            exec_seq,
            node_id,
            name: name?,
        },
        _ => return None,
    })
}

fn chat_event_resource(args: &str) -> Option<CairnResource> {
    let (chat, run_seq, event_seq): (String, i32, i32) = serde_json::from_str(args).ok()?;
    Some(match resolve(&chat)? {
        CairnResource::NodeChat {
            project,
            number,
            exec_seq,
            node_id,
        } => CairnResource::NodeChatEvent {
            project,
            number,
            exec_seq,
            node_id,
            run_seq,
            event_seq,
        },
        CairnResource::TaskChat {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => CairnResource::TaskChatEvent {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            run_seq,
            event_seq,
        },
        _ => return None,
    })
}

#[wasm_bindgen(js_name = canonicalTarget)]
pub fn canonical_target(uri: &str) -> Option<String> {
    match uri.split_once('?') {
        Some((base, query)) => Some(format!("{}?{query}", canonical(base)?)),
        None => canonical(uri),
    }
}

#[wasm_bindgen(js_name = withQuery)]
pub fn with_query(uri: &str, params_json: &str, keys_json: &str) -> Option<String> {
    use cairn_uri::query::{encode_query_params, parse_query_params, QueryParam};

    resolve(uri)?;
    let (base, existing) = uri.split_once('?').unwrap_or((uri, ""));
    let params: Vec<QueryParam> = serde_json::from_str(params_json).ok()?;
    if params.is_empty() {
        return Some(uri.to_owned());
    }
    let keys: Vec<String> = serde_json::from_str(keys_json).ok()?;
    let is_key = |key: &str| keys.iter().any(|known| known == key);
    let mut expected = parse_query_params(existing, is_key).ok()?;
    let added = encode_query_params(&params);
    expected.extend(params);
    let query = if existing.is_empty() {
        added
    } else {
        format!("{existing}&{added}")
    };
    let decoded = parse_query_params(&query, is_key).ok()?;
    (decoded == expected).then(|| format!("{base}?{query}"))
}

#[cfg(test)]
mod tests;
