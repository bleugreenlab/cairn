use super::build::{canonical_project, decode_path_segment};
use super::types::{
    fold_task_path, is_reserved_node_segment, is_valid_write_id, AttachmentRef, AttachmentScopeRef,
    CairnResource, ThreadHome, DEFAULT_BROWSER_SLUG, PROJECT_SCOPE,
};
use crate::thread_name::{check_name, is_flat_thread_name, THREAD_MARKER};

fn parse_thread(project: &str, segments: &[&str]) -> Option<CairnResource> {
    let (name, path) = segments.split_first()?;
    check_name(name).ok()?;
    let project = canonical_project(project);
    let (home, below) = match path {
        [child, below @ ..] if matches!(below.first(), Some(&("attachments" | "images"))) => {
            match ThreadHome::parse_child(name, child) {
                Ok(home) => (home, below),
                Err(_) => (ThreadHome::top(*name), path),
            }
        }
        _ => (ThreadHome::top(*name), path),
    };
    let scope = AttachmentScopeRef::Thread(home);
    Some(match below {
        ["attachments"] => CairnResource::ProjectAttachments { project, scope },
        ["attachments", ordinal] => CairnResource::ProjectAttachment {
            project,
            reference: AttachmentRef::Scoped {
                scope,
                ordinal: parse_positive_i32(ordinal)?,
            },
        },
        ["images"] => CairnResource::ProjectImages { project, scope },
        ["images", ordinal] => CairnResource::ProjectImage {
            project,
            reference: AttachmentRef::Scoped {
                scope,
                ordinal: parse_positive_i32(ordinal)?,
            },
        },
        _ => CairnResource::Thread {
            project,
            home: ThreadHome::top(*name),
            path: path.iter().map(|segment| (*segment).to_string()).collect(),
        },
    })
}

pub fn parse_thread_mention(mention: &str) -> Option<(String, ThreadHome)> {
    let (project, path) = mention.split_once('/')?;
    if path.contains(['?', '#']) {
        return None;
    }
    let path = path
        .strip_prefix(THREAD_MARKER)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(path);
    let uri = format!(
        "{}/{THREAD_MARKER}/{path}",
        crate::build_project_uri(project)
    );
    crate::thread_root(&parse_uri(&uri)?)
}

fn valid_opaque_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 160
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~'))
}

fn valid_reporter_name(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('-')
        && !value.ends_with('-')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn valid_content_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn cairn_executor_name(segment: &str) -> Option<String> {
    crate::normalize_executor_name(segment)
}

pub(crate) fn parse_positive_i32(value: &str) -> Option<i32> {
    value.parse::<i32>().ok().filter(|value| *value > 0)
}

fn parse_non_negative_i32(value: &str) -> Option<i32> {
    value.parse::<i32>().ok().filter(|value| *value >= 0)
}

pub fn removed_executor_verb_refusal(uri: &str) -> Option<String> {
    let identity = uri.split_once('?').map_or(uri, |(identity, _)| identity);
    let rest = identity.strip_prefix("cairn://executors/")?;
    let (name, verb) = rest.split_once('/')?;
    let verb = verb.split('/').next().unwrap_or_default();
    if verb.is_empty() {
        return None;
    }
    let name = cairn_executor_name(name).unwrap_or_else(|| name.to_string());
    Some(format!(
        "`cairn://executors/{name}/{verb}` was removed: desktop automation is the MCP server \
         `cairn://mcp/axon`. Run {{executor:{{name:\"{name}\"}}, commands:[{{target:\"cairn://mcp/axon/{verb}\", \
         payload:{{args_json:{{…}}}}}}]}}; read `cairn://mcp/axon` for each machine's tools."
    ))
}

pub fn is_channel_provider(segment: &str) -> bool {
    matches!(segment, "imessage" | "telegram")
}

pub(crate) fn parse_item_index(segment: &str) -> Option<u32> {
    if !segment.bytes().all(|byte| byte.is_ascii_digit())
        || (segment.len() > 1 && segment.starts_with('0'))
    {
        return None;
    }
    segment.parse().ok()
}

pub fn validate_tool_name(name: &str) -> Result<(), String> {
    if (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        Ok(())
    } else {
        Err("Tool names must contain 1–63 lowercase ASCII letters, digits, or hyphens".into())
    }
}

pub(crate) fn decode_tool_name(segment: &str) -> Result<String, String> {
    let tool = crate::decode_path_segment(segment)?;
    validate_tool_name(&tool)?;
    Ok(tool)
}

pub fn parse_uri(uri: &str) -> Option<CairnResource> {
    let uri = uri.strip_prefix("cairn://")?;

    // WHY: An external MCP resource URI owns its slashes and query; split the gateway first.
    if uri == "mcp" {
        return Some(CairnResource::Mcp {
            server: None,
            resource: None,
        });
    }
    if let Some(rest) = uri.strip_prefix("mcp/") {
        let mut segs = rest.splitn(2, '/');
        let server = segs.next()?;
        if server.is_empty() || server.contains('?') {
            return None;
        }
        let resource = segs.next().filter(|s| !s.is_empty()).map(|s| s.to_string());
        return Some(CairnResource::Mcp {
            server: Some(server.to_string()),
            resource,
        });
    }

    let path = uri.split('?').next()?;
    if path.is_empty() {
        return None;
    }
    let parts: Vec<&str> = path.split('/').collect();
    if parts.iter().any(|part| part.is_empty()) {
        return None;
    }
    let nested_task = match parts.as_slice() {
        [PROJECT_SCOPE, _, number, exec_seq, _, "task", _, "task", _, ..]
            if parse_positive_i32(number).is_some() && parse_positive_i32(exec_seq).is_some() =>
        {
            fold_task_path(&parts, 6)
        }
        _ => None,
    };
    let parts: Vec<&str> = match &nested_task {
        Some((task_path, rest)) => parts[..6]
            .iter()
            .copied()
            .chain([task_path.as_str()])
            .chain(parts[*rest..].iter().copied())
            .collect(),
        None => parts,
    };

    match parts.as_slice() {
        [PROJECT_SCOPE, project, THREAD_MARKER, thread @ ..] => parse_thread(project, thread),
        ["db"] => Some(CairnResource::Db),
        ["db", table] => Some(CairnResource::DbTable {
            table: decode_path_segment(table).ok()?,
        }),
        ["db", table, pk] => Some(CairnResource::DbRow {
            table: decode_path_segment(table).ok()?,
            pk: decode_path_segment(pk).ok()?,
        }),
        ["dev"] => Some(CairnResource::Dev),
        ["dev", "db"] => Some(CairnResource::DevDb),
        ["dev", "pid"] => Some(CairnResource::DevPid),
        ["dev", "launch-ticket"] => Some(CairnResource::DevLaunchTicket),
        ["logs"] => Some(CairnResource::Logs),
        ["channels"] => Some(CairnResource::Channels),
        ["operator"] => Some(CairnResource::Operator),
        ["operator", provider] if is_channel_provider(provider) => {
            Some(CairnResource::OperatorTransport {
                provider: (*provider).to_string(),
            })
        }
        ["channels", provider] if is_channel_provider(provider) => {
            Some(CairnResource::ChannelsProvider {
                provider: (*provider).to_string(),
            })
        }
        ["channels", provider, rest @ ..] if is_channel_provider(provider) => {
            Some(CairnResource::ChannelsConversation {
                provider: (*provider).to_string(),
                path: rest
                    .iter()
                    .map(|segment| decode_path_segment(segment).ok())
                    .collect::<Option<Vec<_>>>()?,
            })
        }
        ["executors"] => Some(CairnResource::Executors),
        ["requests"] => Some(CairnResource::Requests),
        ["requests", id]
            if !id.is_empty()
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')) =>
        {
            Some(CairnResource::Request {
                id: (*id).to_string(),
            })
        }
        ["grants"] => Some(CairnResource::Grants),
        ["grants", id] => Some(CairnResource::Grant {
            id: (*id).to_string(),
        }),
        ["models"] => Some(CairnResource::Models),
        ["models", "catalog"] => Some(CairnResource::ModelsCatalog),
        ["models", "decide"] => Some(CairnResource::ModelsDecide),
        ["models", "embed"] => Some(CairnResource::ModelsEmbed),
        ["models", "complete"] => Some(CairnResource::ModelsComplete),
        ["models", "image"] => Some(CairnResource::ModelsImage),
        ["models", "speak"] => Some(CairnResource::ModelsSpeak),
        ["models", "accounts"] => Some(CairnResource::ModelsAccounts),
        ["models", "accounts", id] => Some(CairnResource::ModelsAccount {
            id: (*id).to_string(),
        }),
        ["models", "usage"] => Some(CairnResource::ModelsUsage),
        ["models", "spend"] => Some(CairnResource::ModelsSpend),
        ["models", "ladder"] => Some(CairnResource::ModelsLadder),
        ["models", "selection"] => Some(CairnResource::ModelsSelection),
        ["models", "embeddings"] => Some(CairnResource::ModelsEmbeddings),
        ["inference"] => Some(CairnResource::Inference),
        ["inference", "profiles"] => Some(CairnResource::InferenceProfiles),
        ["inference", "deployments"] => Some(CairnResource::InferenceDeployments),
        ["inference", "deployments", id] => Some(CairnResource::InferenceDeployment {
            id: (*id).to_string(),
        }),
        ["inference", "pools"] => Some(CairnResource::InferencePools),
        ["inference", "requests"] => Some(CairnResource::InferenceRequests),
        ["inference", "models"] => Some(CairnResource::InferenceModels),
        ["inference", "models", owner, name] => Some(CairnResource::InferenceModel {
            name: format!("{owner}/{name}"),
        }),
        ["inference", "profiles", id] => Some(CairnResource::InferenceProfile {
            id: (*id).to_string(),
        }),
        ["inference", "verifications"] => Some(CairnResource::InferenceVerifications),
        ["inference", "verifications", id] => Some(CairnResource::InferenceVerification {
            id: (*id).to_string(),
        }),
        ["inference", "models", owner, name, "files"] => Some(CairnResource::InferenceModelFiles {
            name: format!("{owner}/{name}"),
        }),
        ["inference", "pools", pool, "hardware"] => Some(CairnResource::InferencePoolHardware {
            pool: (*pool).to_string(),
        }),
        ["inference", "fit"] => Some(CairnResource::InferenceFit),
        ["inference", "templates"] => Some(CairnResource::InferenceTemplates),
        ["inference", "templates", id] => Some(CairnResource::InferenceTemplate {
            id: (*id).to_string(),
        }),
        ["inference", "generations"] => Some(CairnResource::InferenceGenerations),
        ["inference", "generations", id] => Some(CairnResource::InferenceGeneration {
            id: (*id).to_string(),
        }),
        ["inference", "runs"] => Some(CairnResource::InferenceRuns),
        ["inference", "runs", id] => Some(CairnResource::InferenceRun {
            id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
        }),
        ["models", "sessions"] => Some(CairnResource::ModelsSessions),
        ["models", "sessions", id] => Some(CairnResource::ModelsSession {
            id: (*id).to_string(),
        }),
        ["models", "clients"] => Some(CairnResource::ModelsClients),
        ["models", "clients", id] => Some(CairnResource::ModelsClient {
            id: (*id).to_string(),
        }),
        ["models", "clients", id, "messages"] => Some(CairnResource::ModelsClientMessages {
            id: (*id).to_string(),
        }),
        ["executors", name] => {
            cairn_executor_name(name).map(|name| CairnResource::Executor { name })
        }
        ["executors", name, "lease"] => {
            cairn_executor_name(name).map(|name| CairnResource::ExecutorLease { name })
        }
        ["bug"] => Some(CairnResource::Bug),
        ["rebuilds"] => Some(CairnResource::Rebuilds),
        ["rebuilds", id] if valid_opaque_id(id) => Some(CairnResource::Rebuild {
            id: (*id).to_string(),
        }),
        ["reporters"] => Some(CairnResource::Reporters),
        ["reporters", name] if valid_reporter_name(name) => Some(CairnResource::Reporter {
            name: (*name).to_string(),
        }),
        ["help"] => Some(CairnResource::Help),
        ["search", "web"] => Some(CairnResource::SearchWeb),
        ["search"] => Some(CairnResource::WorkspaceSearch),
        ["searches"] => Some(CairnResource::Searches),
        ["searches", id] => Some(CairnResource::StoredSearch {
            id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
        }),
        ["packs"] => Some(CairnResource::Packs),
        ["packs", pack_id] => Some(CairnResource::Pack {
            pack_id: pack_id.to_string(),
        }),
        ["packs", pack_id, kind, name] => Some(CairnResource::PackItem {
            pack_id: (*pack_id).to_string(),
            item_kind: crate::LibraryKind::from_dir(kind)?,
            name: (*name).to_string(),
        }),
        ["skills"] => Some(CairnResource::Skills),
        ["skills", skill_id, rest @ ..] => Some(CairnResource::Skill {
            skill_id: (*skill_id).to_string(),
            path: rest.iter().map(|segment| (*segment).to_string()).collect(),
        }),
        [PROJECT_SCOPE, project, "vcs", op] => {
            let project = canonical_project(project);
            match *op {
                "diff" => Some(CairnResource::ProjectVcsDiff { project }),
                "ancestry" => Some(CairnResource::ProjectVcsAncestry { project }),
                "log" => Some(CairnResource::ProjectVcsLog { project }),
                "blame" => Some(CairnResource::ProjectVcsBlame { project }),
                _ => None,
            }
        }
        [PROJECT_SCOPE, project, "check-results", revision] if !revision.is_empty() => {
            Some(CairnResource::ProjectCheckResults {
                project: canonical_project(project),
                revision: (*revision).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "check-observations", handle] if !handle.is_empty() => {
            Some(CairnResource::ProjectCheckObservation {
                project: canonical_project(project),
                handle: (*handle).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "check-requests", id] if !id.is_empty() => {
            Some(CairnResource::ProjectCheckRequest {
                project: canonical_project(project),
                id: (*id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "requests", id] if !id.is_empty() => {
            Some(CairnResource::ProjectRequest {
                project: canonical_project(project),
                id: (*id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "images", hash] if valid_content_hash(hash) => {
            Some(CairnResource::ProjectImage {
                project: canonical_project(project),
                reference: AttachmentRef::Hash((*hash).to_string()),
            })
        }
        [PROJECT_SCOPE, project, "attachments", hash] if valid_content_hash(hash) => {
            Some(CairnResource::ProjectAttachment {
                project: canonical_project(project),
                reference: AttachmentRef::Hash((*hash).to_string()),
            })
        }
        [PROJECT_SCOPE, project, "images"] => Some(CairnResource::ProjectImages {
            project: canonical_project(project),
            scope: AttachmentScopeRef::Project,
        }),
        [PROJECT_SCOPE, project, "images", ordinal] => Some(CairnResource::ProjectImage {
            project: canonical_project(project),
            reference: AttachmentRef::Scoped {
                scope: AttachmentScopeRef::Project,
                ordinal: parse_positive_i32(ordinal)?,
            },
        }),
        [PROJECT_SCOPE, project, "attachments"] => Some(CairnResource::ProjectAttachments {
            project: canonical_project(project),
            scope: AttachmentScopeRef::Project,
        }),
        [PROJECT_SCOPE, project, "attachments", ordinal] => {
            Some(CairnResource::ProjectAttachment {
                project: canonical_project(project),
                reference: AttachmentRef::Scoped {
                    scope: AttachmentScopeRef::Project,
                    ordinal: parse_positive_i32(ordinal)?,
                },
            })
        }
        [PROJECT_SCOPE, project, "skills"] => Some(CairnResource::ProjectSkills {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "skills", skill_id, rest @ ..] => {
            Some(CairnResource::ProjectSkill {
                project: canonical_project(project),
                skill_id: (*skill_id).to_string(),
                path: rest.iter().map(|segment| (*segment).to_string()).collect(),
            })
        }
        [PROJECT_SCOPE, project, "references"] => Some(CairnResource::ProjectReferences {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "references", name] => Some(CairnResource::ProjectReference {
            project: canonical_project(project),
            name: (*name).to_string(),
        }),
        ["settings"] => Some(CairnResource::Settings),
        ["settings", section] => Some(CairnResource::SettingsSection {
            section: crate::SettingsSection::parse(section)?,
        }),
        ["projects"] => Some(CairnResource::Projects),
        ["labels"] => Some(CairnResource::Labels),
        ["labels", label_id] => Some(CairnResource::Label {
            label_id: (*label_id).to_string(),
        }),
        ["workflows"] => Some(CairnResource::Workflows),
        ["workflows", workflow_id] => Some(CairnResource::Workflow {
            workflow_id: (*workflow_id).to_string(),
        }),
        [PROJECT_SCOPE, project, "workflows"] => Some(CairnResource::ProjectWorkflows {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "workflows", workflow_id] => {
            Some(CairnResource::ProjectWorkflow {
                project: canonical_project(project),
                workflow_id: (*workflow_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "services"] => Some(CairnResource::ProjectServices {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "services", service] => Some(CairnResource::ProjectService {
            project: canonical_project(project),
            service: (*service).to_string(),
        }),
        [PROJECT_SCOPE, project, "services", service, "status"] => {
            Some(CairnResource::ProjectServiceStatus {
                project: canonical_project(project),
                service: (*service).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "publish"] => Some(CairnResource::ProjectPublish {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "publish", id] if valid_opaque_id(id) => {
            Some(CairnResource::ProjectPublication {
                project: canonical_project(project),
                id: (*id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "publish", id, target, leg, "log"]
            if valid_opaque_id(id) && valid_opaque_id(target) && valid_opaque_id(leg) =>
        {
            Some(CairnResource::ProjectPublicationLegLog {
                project: canonical_project(project),
                id: (*id).to_string(),
                target: (*target).to_string(),
                leg: (*leg).to_string(),
            })
        }
        [PROJECT_SCOPE, _, "publish", ..] => None,
        [PROJECT_SCOPE, project, "services", service, "log"] => {
            Some(CairnResource::ProjectServiceLog {
                project: canonical_project(project),
                service: (*service).to_string(),
            })
        }
        ["routes", "events"] => Some(CairnResource::WorkspaceEvents),
        ["routes", "events", id] => Some(CairnResource::WorkspaceEvent {
            id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
        }),
        [PROJECT_SCOPE, project, "events"] => Some(CairnResource::ProjectEvents {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "events", "feedback"] => {
            Some(CairnResource::ProjectEventFeedback {
                project: canonical_project(project),
            })
        }
        [PROJECT_SCOPE, project, "events", "endpoints"] => {
            Some(CairnResource::ProjectEventEndpoints {
                project: canonical_project(project),
            })
        }
        [PROJECT_SCOPE, project, "events", "endpoints", name] => {
            Some(CairnResource::ProjectEventEndpoint {
                project: canonical_project(project),
                name: (*name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "events", "endpoints", name, "deliveries", id] => {
            Some(CairnResource::ProjectEventDelivery {
                project: canonical_project(project),
                name: (*name).to_string(),
                id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
            })
        }
        [PROJECT_SCOPE, project, "events", id] => Some(CairnResource::ProjectEvent {
            project: canonical_project(project),
            id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
        }),
        ["routes"] => Some(CairnResource::Routes),
        ["routes", route_id] => Some(CairnResource::Route {
            route_id: (*route_id).to_string(),
        }),
        ["routes", route_id, "history"] => Some(CairnResource::RouteHistory {
            route_id: (*route_id).to_string(),
        }),
        ["routes", route_id, "history", seq] => Some(CairnResource::RouteHistoryEntry {
            route_id: (*route_id).to_string(),
            seq: seq.parse::<i64>().ok().filter(|x| *x > 0)?,
        }),
        [PROJECT_SCOPE, project, "routes"] => Some(CairnResource::ProjectRoutes {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "routes", route_id] => Some(CairnResource::ProjectRoute {
            project: canonical_project(project),
            route_id: (*route_id).to_string(),
        }),
        [PROJECT_SCOPE, project, "routes", route_id, "history"] => {
            Some(CairnResource::ProjectRouteHistory {
                project: canonical_project(project),
                route_id: (*route_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "routes", route_id, "history", seq] => {
            Some(CairnResource::ProjectRouteHistoryEntry {
                project: canonical_project(project),
                route_id: (*route_id).to_string(),
                seq: seq.parse::<i64>().ok().filter(|x| *x > 0)?,
            })
        }
        ["responses"] => Some(CairnResource::Responses),
        ["responses", response_id] => Some(CairnResource::Response {
            response_id: (*response_id).to_string(),
        }),
        ["responses", response_id, "history"] => Some(CairnResource::ResponseHistory {
            response_id: (*response_id).to_string(),
        }),
        ["responses", response_id, "history", seq] => Some(CairnResource::ResponseHistoryEntry {
            response_id: (*response_id).to_string(),
            seq: seq.parse::<i64>().ok().filter(|seq| *seq > 0)?,
        }),
        [PROJECT_SCOPE, project, "responses"] => Some(CairnResource::ProjectResponses {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "responses", response_id] => {
            Some(CairnResource::ProjectResponse {
                project: canonical_project(project),
                response_id: (*response_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "responses", response_id, "history"] => {
            Some(CairnResource::ProjectResponseHistory {
                project: canonical_project(project),
                response_id: (*response_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "responses", response_id, "history", seq] => {
            Some(CairnResource::ProjectResponseHistoryEntry {
                project: canonical_project(project),
                response_id: (*response_id).to_string(),
                seq: seq.parse::<i64>().ok().filter(|seq| *seq > 0)?,
            })
        }
        ["agents"] => Some(CairnResource::Agents),
        ["agents", agent_id] => Some(CairnResource::Agent {
            agent_id: (*agent_id).to_string(),
        }),
        [PROJECT_SCOPE, project, "agents"] => Some(CairnResource::ProjectAgents {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "agents", agent_id] => Some(CairnResource::ProjectAgent {
            project: canonical_project(project),
            agent_id: (*agent_id).to_string(),
        }),
        ["addons"] => Some(CairnResource::Addons),
        ["addons", addon_id] => Some(CairnResource::Addon {
            addon_id: (*addon_id).to_string(),
        }),
        [PROJECT_SCOPE, project, "addons"] => Some(CairnResource::ProjectAddons {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "addons", addon_id] => Some(CairnResource::ProjectAddon {
            project: canonical_project(project),
            addon_id: (*addon_id).to_string(),
        }),
        ["posts"] => Some(CairnResource::Posts),
        ["posts", id] => Some(CairnResource::Post {
            id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
        }),
        ["posts", id, "comments", comment] => Some(CairnResource::PostComment {
            post_id: id.parse::<i64>().ok().filter(|id| *id > 0)?,
            comment_id: comment.parse::<i64>().ok().filter(|id| *id > 0)?,
        }),
        ["actions"] => Some(CairnResource::Actions),
        ["actions", action_id] => Some(CairnResource::Action {
            action_id: (*action_id).to_string(),
        }),
        [PROJECT_SCOPE, project, "actions"] => Some(CairnResource::ProjectActions {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "actions", action_id] => Some(CairnResource::ProjectAction {
            project: canonical_project(project),
            action_id: (*action_id).to_string(),
        }),
        [PROJECT_SCOPE, project, "symbols"] => Some(CairnResource::ProjectSymbols {
            project: canonical_project(project),
            symbol: None,
        }),
        [PROJECT_SCOPE, project, "symbols", symbol] => Some(CairnResource::ProjectSymbols {
            project: canonical_project(project),
            symbol: Some((*symbol).to_string()),
        }),
        [PROJECT_SCOPE, project, "search"] => Some(CairnResource::ProjectSearch {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project] => Some(CairnResource::Project {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "posts"] => Some(CairnResource::ProjectPosts {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "tenets"] => Some(CairnResource::ProjectTenets {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "tenets", key] if !key.is_empty() => {
            Some(CairnResource::ProjectTenet {
                project: canonical_project(project),
                key: (*key).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "all"] => Some(CairnResource::ProjectAll {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "pages"] => Some(CairnResource::ProjectPages {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "codemap"] => Some(CairnResource::ProjectCodemap {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "impact"] => Some(CairnResource::ProjectImpact {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "map"] => Some(CairnResource::ProjectMap {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "queue"] => Some(CairnResource::ProjectQueue {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "home"] => Some(CairnResource::ProjectHome {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "notices"] => Some(CairnResource::ProjectNotices {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "headlines"] => Some(CairnResource::ProjectHeadlines {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "issues"] => Some(CairnResource::ProjectIssues {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "previews"] => Some(CairnResource::ProjectPreviews {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "pull-requests"] => Some(CairnResource::ProjectPullRequests {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "metrics"] => Some(CairnResource::ProjectMetrics {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "metrics", name] => Some(CairnResource::ProjectMetric {
            project: canonical_project(project),
            name: decode_path_segment(name).ok()?,
        }),
        [PROJECT_SCOPE, project, "roadmaps"] => Some(CairnResource::ProjectRoadmaps {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "roadmaps", slug] => Some(CairnResource::ProjectRoadmap {
            project: canonical_project(project),
            slug: decode_path_segment(slug).ok()?,
        }),
        [PROJECT_SCOPE, project, "threads"] => Some(CairnResource::ProjectThreads {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "messages"] => Some(CairnResource::ProjectMessages {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "messages", id] if !id.is_empty() => {
            Some(CairnResource::ProjectMessage {
                project: canonical_project(project),
                id: (*id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "settings"] => Some(CairnResource::ProjectSettings {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "settings", section] => {
            Some(CairnResource::ProjectSettingsSection {
                project: canonical_project(project),
                section: crate::SettingsSection::parse_project(section)?,
            })
        }
        [PROJECT_SCOPE, project, "preferences"] => Some(CairnResource::ProjectPreferences {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "terminal", slug, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::ProjectTerminal {
                    project: canonical_project(project),
                    slug: (*slug).to_string(),
                },
            })
        }
        [PROJECT_SCOPE, project, "terminal", slug] => Some(CairnResource::ProjectTerminal {
            project: canonical_project(project),
            slug: (*slug).to_string(),
        }),
        [PROJECT_SCOPE, project, "browser", slug, "network", request_id]
            if valid_opaque_id(request_id) =>
        {
            Some(CairnResource::ProjectBrowserNetworkRequest {
                project: canonical_project(project),
                slug: (*slug).to_string(),
                request_id: (*request_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, "browser", slug] => Some(CairnResource::ProjectBrowser {
            project: canonical_project(project),
            slug: (*slug).to_string(),
        }),
        [PROJECT_SCOPE, project, "browser"] => Some(CairnResource::ProjectBrowser {
            project: canonical_project(project),
            slug: DEFAULT_BROWSER_SLUG.to_string(),
        }),
        [PROJECT_SCOPE, project, "channels"] => Some(CairnResource::ProjectChannels {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, "channels", "linear"] => {
            Some(CairnResource::ProjectLinearChannel {
                project: canonical_project(project),
            })
        }
        [PROJECT_SCOPE, project, "channels", "linear", "sessions", number] => {
            Some(CairnResource::ProjectLinearSession {
                project: canonical_project(project),
                number: number.parse::<i64>().ok().filter(|number| *number > 0)?,
            })
        }
        // WHY: stands in for a project noun added after NAMES_NEVER_FLAT_THREADS closed.
        // A real one is written the same way: exact arms here, never `rest @ ..`.
        #[cfg(test)]
        [PROJECT_SCOPE, project, "example-noun"] => Some(CairnResource::ProjectMap {
            project: canonical_project(project),
        }),
        [PROJECT_SCOPE, project, name, ..] if is_flat_thread_name(name) => {
            parse_thread(project, &parts[2..])
        }
        [PROJECT_SCOPE, project, number] => Some(CairnResource::Issue {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
        }),
        [PROJECT_SCOPE, project, number, "changed"] => Some(CairnResource::Changed {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
        }),
        [PROJECT_SCOPE, project, number, "preview"] => Some(CairnResource::IssuePreview {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
        }),
        [PROJECT_SCOPE, project, number, "messages"] => Some(CairnResource::IssueMessages {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
        }),
        [PROJECT_SCOPE, project, number, "executions"] => Some(CairnResource::IssueExecutions {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
        }),
        [PROJECT_SCOPE, project, number, "comments"] => Some(CairnResource::IssueComments {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
        }),
        [PROJECT_SCOPE, project, number, "comments", comment_seq] => {
            Some(CairnResource::IssueComment {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                comment_seq: parse_positive_i32(comment_seq)?,
            })
        }
        [PROJECT_SCOPE, project, number, "images"] => Some(CairnResource::ProjectImages {
            project: canonical_project(project),
            scope: AttachmentScopeRef::Issue(parse_positive_i32(number)?),
        }),
        [PROJECT_SCOPE, project, number, "images", ordinal] => Some(CairnResource::ProjectImage {
            project: canonical_project(project),
            reference: AttachmentRef::Scoped {
                scope: AttachmentScopeRef::Issue(parse_positive_i32(number)?),
                ordinal: parse_positive_i32(ordinal)?,
            },
        }),
        [PROJECT_SCOPE, project, number, "attachments"] => {
            Some(CairnResource::ProjectAttachments {
                project: canonical_project(project),
                scope: AttachmentScopeRef::Issue(parse_positive_i32(number)?),
            })
        }
        [PROJECT_SCOPE, project, number, "attachments", ordinal] => {
            Some(CairnResource::ProjectAttachment {
                project: canonical_project(project),
                reference: AttachmentRef::Scoped {
                    scope: AttachmentScopeRef::Issue(parse_positive_i32(number)?),
                    ordinal: parse_positive_i32(ordinal)?,
                },
            })
        }
        [PROJECT_SCOPE, project, number, "executions", exec_seq] => {
            Some(CairnResource::IssueExecution {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
            })
        }
        // WHY: Match literal families and thread paths before node arms; numeric conversion with `?` ends parsing.
        [PROJECT_SCOPE, project, number, exec_seq, node_id] => Some(CairnResource::Node {
            project: canonical_project(project),
            number: parse_positive_i32(number)?,
            exec_seq: parse_positive_i32(exec_seq)?,
            node_id: (*node_id).to_string(),
        }),
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "eras"] => {
            Some(CairnResource::NodeEras {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "eras", era_seq] => {
            Some(CairnResource::NodeEra {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                era_seq: parse_positive_i32(era_seq)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "pages"] => {
            Some(CairnResource::NodePages {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "pages", name] => {
            Some(CairnResource::NodePage {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                name: (*name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "pages", name, "log"] => {
            Some(CairnResource::NodePageLog {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                name: (*name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "chat"] => {
            Some(CairnResource::NodeChat {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "chat", "raw"] => {
            Some(CairnResource::NodeChatRaw {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "chat", "turn", turn_seq] => {
            Some(CairnResource::NodeChatTurn {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                turn_seq: parse_non_negative_i32(turn_seq)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "chat", run_seq, event_seq] => {
            Some(CairnResource::NodeChatEvent {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                run_seq: parse_positive_i32(run_seq)?,
                event_seq: parse_non_negative_i32(event_seq)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "artifact"] => {
            Some(CairnResource::NodeArtifact {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "diff"] => {
            Some(CairnResource::NodeDiff {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "impact"] => {
            Some(CairnResource::NodeImpact {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "rebase"] => {
            Some(CairnResource::NodeRebase {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "upstream-sync"] => {
            Some(CairnResource::NodeUpstreamSync {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "preview"] => {
            Some(CairnResource::NodePreview {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "metrics"]
        | [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", _, "metrics"] => {
            Some(CairnResource::NodeMetrics {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "symbols"] => {
            Some(CairnResource::NodeSymbols {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                symbol: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "symbols", symbol] => {
            Some(CairnResource::NodeSymbols {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                symbol: Some((*symbol).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "todos"] => {
            Some(CairnResource::JobTodos {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "search"] => {
            Some(CairnResource::JobSearch {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "searches"] => {
            Some(CairnResource::NodeSearches {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "feed"] => {
            Some(CairnResource::HomeFeed {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "relevant"] => {
            Some(CairnResource::NodeRelevant {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "tasks"] => {
            Some(CairnResource::NodeTasks {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "agent-calls"] => {
            Some(CairnResource::NodeAgentCalls {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "wakes"] => {
            Some(CairnResource::NodeWakes {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "checks"] => {
            Some(CairnResource::NodeChecks {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "checks", "requests"] => {
            Some(CairnResource::NodeCheckRequests {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "batches"] => {
            Some(CairnResource::NodeBatches {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "batches", request_id, "items", item, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::NodeBatchItem {
                    project: canonical_project(project),
                    number: parse_positive_i32(number)?,
                    exec_seq: parse_positive_i32(exec_seq)?,
                    node_id: (*node_id).to_string(),
                    request_id: (*request_id).to_string(),
                    item: parse_item_index(item)?,
                },
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "batches", request_id] => {
            Some(CairnResource::NodeBatch {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                request_id: (*request_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "calls"] => {
            Some(CairnResource::NodeCalls {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "calls", call, "items", item, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::NodeCallItem {
                    project: canonical_project(project),
                    number: parse_positive_i32(number)?,
                    exec_seq: parse_positive_i32(exec_seq)?,
                    node_id: (*node_id).to_string(),
                    call: parse_positive_i32(call)?,
                    item: parse_item_index(item)?,
                },
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "calls", call] => {
            Some(CairnResource::NodeCall {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                call: parse_positive_i32(call)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "writes", write_id]
            if is_valid_write_id(write_id) =>
        {
            Some(CairnResource::NodeWrite {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                write_id: (*write_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "scratch", rest @ ..] => {
            Some(CairnResource::NodeScratch {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                path: crate::scratch::parse_segments(rest).ok()?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "tools"] => {
            Some(CairnResource::NodeTools {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "tools", tool] => {
            Some(CairnResource::NodeTool {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                tool: decode_tool_name(tool).ok()?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "questions"] => {
            Some(CairnResource::NodeQuestions {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "questions", segment] => {
            Some(CairnResource::NodeQuestion {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                segment: (*segment).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "permissions"] => {
            Some(CairnResource::NodePermissions {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "permissions", segment] => {
            Some(CairnResource::NodePermission {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                segment: (*segment).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "messages"] => {
            Some(CairnResource::NodeMessages {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "progress"] => {
            Some(CairnResource::NodeProgress {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "todos"] => {
            Some(CairnResource::JobTodos {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: Some((*task_name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "search"] => {
            Some(CairnResource::JobSearch {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: Some((*task_name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "searches"] => {
            Some(CairnResource::NodeSearches {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: Some((*task_name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "feed"] => {
            Some(CairnResource::HomeFeed {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: Some((*task_name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "relevant"] => {
            Some(CairnResource::NodeRelevant {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: Some((*task_name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "tasks"] => {
            Some(CairnResource::NodeTasks {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: Some((*task_name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "terminal", slug, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::NodeTerminal {
                    project: canonical_project(project),
                    number: parse_positive_i32(number)?,
                    exec_seq: parse_positive_i32(exec_seq)?,
                    node_id: (*node_id).to_string(),
                    slug: (*slug).to_string(),
                },
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "terminal", slug] => {
            Some(CairnResource::NodeTerminal {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                slug: (*slug).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "repl", slug] => {
            Some(CairnResource::NodeRepl {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                slug: (*slug).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "terminal", slug, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::TaskTerminal {
                    project: canonical_project(project),
                    number: parse_positive_i32(number)?,
                    exec_seq: parse_positive_i32(exec_seq)?,
                    node_id: (*node_id).to_string(),
                    task_name: (*task_name).to_string(),
                    slug: (*slug).to_string(),
                },
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "terminal", slug] => {
            Some(CairnResource::TaskTerminal {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                slug: (*slug).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "browser", slug, "network", request_id]
            if valid_opaque_id(request_id) =>
        {
            Some(CairnResource::NodeBrowserNetworkRequest {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                slug: (*slug).to_string(),
                request_id: (*request_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "browser", slug] => {
            Some(CairnResource::NodeBrowser {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                slug: (*slug).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "browser"] => {
            Some(CairnResource::NodeBrowser {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                slug: DEFAULT_BROWSER_SLUG.to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "browser", slug, "network", request_id]
            if valid_opaque_id(request_id) =>
        {
            Some(CairnResource::TaskBrowserNetworkRequest {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                slug: (*slug).to_string(),
                request_id: (*request_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "browser", slug] => {
            Some(CairnResource::TaskBrowser {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                slug: (*slug).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "browser"] => {
            Some(CairnResource::TaskBrowser {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                slug: DEFAULT_BROWSER_SLUG.to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name] => {
            Some(CairnResource::Task {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "chat"] => {
            Some(CairnResource::TaskChat {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "chat", "raw"] => {
            Some(CairnResource::TaskChatRaw {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "chat", "turn", turn_seq] => {
            Some(CairnResource::TaskChatTurn {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                turn_seq: parse_non_negative_i32(turn_seq)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "chat", run_seq, event_seq] => {
            Some(CairnResource::TaskChatEvent {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                run_seq: parse_positive_i32(run_seq)?,
                event_seq: parse_non_negative_i32(event_seq)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "batches"] => {
            Some(CairnResource::TaskBatches {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "batches", request_id, "items", item, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::TaskBatchItem {
                    project: canonical_project(project),
                    number: parse_positive_i32(number)?,
                    exec_seq: parse_positive_i32(exec_seq)?,
                    node_id: (*node_id).to_string(),
                    task_name: (*task_name).to_string(),
                    request_id: (*request_id).to_string(),
                    item: parse_item_index(item)?,
                },
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "batches", request_id] => {
            Some(CairnResource::TaskBatch {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                request_id: (*request_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "calls"] => {
            Some(CairnResource::TaskCalls {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "calls", call, "items", item, "output"] => {
            Some(CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::TaskCallItem {
                    project: canonical_project(project),
                    number: parse_positive_i32(number)?,
                    exec_seq: parse_positive_i32(exec_seq)?,
                    node_id: (*node_id).to_string(),
                    task_name: (*task_name).to_string(),
                    call: parse_positive_i32(call)?,
                    item: parse_item_index(item)?,
                },
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "calls", call] => {
            Some(CairnResource::TaskCall {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                call: parse_positive_i32(call)?,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "writes", write_id]
            if is_valid_write_id(write_id) =>
        {
            Some(CairnResource::TaskWrite {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                write_id: (*write_id).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "checks"] => {
            Some(CairnResource::TaskChecks {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "checks", "requests"] => {
            Some(CairnResource::TaskCheckRequests {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "artifact"] => {
            Some(CairnResource::TaskArtifact {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                name: None,
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "messages"] => {
            Some(CairnResource::TaskMessages {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "permissions"] => {
            Some(CairnResource::TaskPermissions {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "permissions", segment] => {
            Some(CairnResource::TaskPermission {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                segment: (*segment).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "questions"] => {
            Some(CairnResource::TaskQuestions {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, "questions", segment] => {
            Some(CairnResource::TaskQuestion {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                segment: (*segment).to_string(),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, "task", task_name, name]
            if !is_reserved_node_segment(name) =>
        {
            Some(CairnResource::TaskArtifact {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                task_name: (*task_name).to_string(),
                name: Some((*name).to_string()),
            })
        }
        [PROJECT_SCOPE, project, number, exec_seq, node_id, name]
            if !is_reserved_node_segment(name) =>
        {
            Some(CairnResource::NodeArtifact {
                project: canonical_project(project),
                number: parse_positive_i32(number)?,
                exec_seq: parse_positive_i32(exec_seq)?,
                node_id: (*node_id).to_string(),
                name: Some((*name).to_string()),
            })
        }
        _ => None,
    }
}

pub fn parse_transcript_event_uri(uri: &str) -> Option<CairnResource> {
    let resource = crate::delegate_thread_descendant(parse_uri(uri)?).ok()?;
    match resource {
        CairnResource::NodeChatEvent {
            run_seq, event_seq, ..
        }
        | CairnResource::TaskChatEvent {
            run_seq, event_seq, ..
        } if run_seq > 0 && event_seq >= 0 => Some(resource),
        _ => None,
    }
}
