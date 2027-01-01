use std::fmt::Display;

use crate::percent::decode_component;
use crate::{
    build_thread_uri, is_storage_id_segment, AttachmentRef, AttachmentScopeRef, CairnResource,
    NodeAddress, ThreadHome,
};

/// Display names a caller already knows for the job an address names, used in
/// place of the raw URI segments. The fields mirror `ResourceLabelOptions` in
/// `packages/ui/src/uri.ts`, and with the `serde` feature the JSON form is
/// `{"nodeLabel": .., "taskLabel": ..}`, either key optional.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Deserialize),
    serde(rename_all = "camelCase", default, deny_unknown_fields)
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LabelContext {
    /// Replaces the node segment (`builder`) of a node-family address.
    pub node_label: Option<String>,
    /// Replaces the task segment of a task-family address.
    pub task_label: Option<String>,
}

struct Job<'a> {
    project: &'a str,
    number: i32,
    exec_seq: i32,
    node_id: &'a str,
    task: Option<&'a str>,
}

impl<'a> Job<'a> {
    fn node(project: &'a str, number: i32, exec_seq: i32, node_id: &'a str) -> Self {
        Self {
            project,
            number,
            exec_seq,
            node_id,
            task: None,
        }
    }

    fn task(project: &'a str, number: i32, exec_seq: i32, node_id: &'a str, task: &'a str) -> Self {
        Self {
            task: Some(task),
            ..Self::node(project, number, exec_seq, node_id)
        }
    }

    fn maybe_task(
        project: &'a str,
        number: i32,
        exec_seq: i32,
        node_id: &'a str,
        task: &'a Option<String>,
    ) -> Self {
        Self {
            task: task.as_deref(),
            ..Self::node(project, number, exec_seq, node_id)
        }
    }
}

fn key(project: &str) -> String {
    project.to_lowercase()
}

fn in_project(project: &str, leaf: impl Display) -> String {
    format!("{} / {leaf}", key(project))
}

fn issue(project: &str, number: i32) -> String {
    format!("{}/{number}", key(project))
}

fn in_issue(project: &str, number: i32, leaf: impl Display) -> String {
    format!("{} / {leaf}", issue(project, number))
}

fn scope_base(project: &str, scope: &AttachmentScopeRef) -> String {
    match scope {
        AttachmentScopeRef::Issue(number) => issue(project, *number),
        AttachmentScopeRef::Thread(home) => format!("{}/{}", key(project), home.path()),
        AttachmentScopeRef::Project => key(project),
    }
}

fn attachment(project: &str, reference: &AttachmentRef, noun: &str) -> String {
    match reference {
        AttachmentRef::Scoped { scope, ordinal } => {
            format!("{} / {noun} {ordinal}", scope_base(project, scope))
        }
        AttachmentRef::Hash(_) => in_project(project, noun),
    }
}

fn thread(project: &str, home: &ThreadHome, uri: &str) -> String {
    let base = format!("{}/{}", key(project), home.path());
    let path = uri.split('?').next().unwrap_or(uri);
    let below = path
        .strip_prefix(build_thread_uri(project, home).as_str())
        .unwrap_or_default();
    match below.rsplit('/').next().filter(|leaf| !leaf.is_empty()) {
        Some(leaf) => format!(
            "{base} / {}",
            decode_component(leaf).unwrap_or_else(|_| leaf.to_string())
        ),
        None => base,
    }
}

fn channel_provider_name(provider: &str) -> &str {
    match provider {
        "imessage" => "iMessage",
        "telegram" => "Telegram",
        other => other,
    }
}

fn handle_label(segment: &str) -> String {
    if is_storage_id_segment(segment) {
        segment.chars().take(8).collect()
    } else {
        segment.to_string()
    }
}

fn workspace(word: &str, id: Option<&str>) -> String {
    match id {
        Some(id) => format!("{word} {id}"),
        None => word.to_string(),
    }
}

fn capitalized(word: &str) -> String {
    let mut chars = word.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn with_path(label: String, path: &[String]) -> String {
    if path.is_empty() {
        label
    } else {
        format!("{label} / {}", path.join("/"))
    }
}

fn symbol_leaf(symbol: &Option<String>) -> String {
    match symbol {
        Some(symbol) => format!("symbol {symbol}"),
        None => "symbols".to_string(),
    }
}

impl CairnResource {
    pub fn label(&self, ctx: &LabelContext) -> String {
        match self {
            Self::Posts => "Posts".to_string(),
            Self::Post { id } => format!("Post {id}"),
            Self::PostComment {
                post_id,
                comment_id,
            } => format!("Post {post_id} / comment {comment_id}"),
            Self::Settings => "Settings".to_string(),
            Self::SettingsSection { section } => format!("Settings / {section}"),
            Self::Projects => "Projects".to_string(),
            Self::Packs => "Packs".to_string(),
            Self::Pack { pack_id } => workspace("Pack", Some(pack_id)),
            Self::PackItem {
                pack_id,
                item_kind,
                name,
            } => format!(
                "{} (pack {pack_id})",
                workspace(&capitalized(item_kind.as_str()), Some(name))
            ),
            Self::Skills => "Skills".to_string(),
            Self::Skill { skill_id, path } => with_path(workspace("Skill", Some(skill_id)), path),
            Self::Labels => "Labels".to_string(),
            Self::Label { label_id } => workspace("Label", Some(label_id)),
            Self::Workflows => "Workflows".to_string(),
            Self::Workflow { workflow_id } => workspace("Workflow", Some(workflow_id)),
            Self::Routes => "Routes".to_string(),
            Self::Route { route_id } => workspace("Route", Some(route_id)),
            Self::RouteHistory { route_id } => format!("Route {route_id} / history"),
            Self::RouteHistoryEntry { route_id, seq } => {
                format!("Route {route_id} / history {seq}")
            }
            Self::WorkspaceEvents => "Events".to_string(),
            Self::WorkspaceEvent { id } => format!("Event {id}"),
            Self::Responses => "Responses".to_string(),
            Self::Response { response_id } => workspace("Response", Some(response_id)),
            Self::ResponseHistory { response_id } => format!("Response {response_id} / history"),
            Self::ResponseHistoryEntry { response_id, seq } => {
                format!("Response {response_id} / history {seq}")
            }
            Self::Agents => "Agents".to_string(),
            Self::Agent { agent_id } => workspace("Agent", Some(agent_id)),
            Self::Addons => "Addons".to_string(),
            Self::Addon { addon_id } => workspace("Addon", Some(addon_id)),
            Self::Actions => "Actions".to_string(),
            Self::Action { action_id } => workspace("Action", Some(action_id)),
            Self::Db => "Database".to_string(),
            Self::DbTable { table } => workspace("Database", Some(table)),
            Self::DbRow { table, pk } => format!("Database {table} / {pk}"),
            Self::Dev => "Dev".to_string(),
            Self::DevDb => "Dev db".to_string(),
            Self::DevPid => "Dev pid".to_string(),
            Self::DevLaunchTicket => "Dev launch ticket".to_string(),
            Self::Logs => "Logs".to_string(),
            Self::Channels => "Channels".to_string(),
            Self::ChannelsProvider { provider } => {
                format!("{} channels", channel_provider_name(provider))
            }
            Self::ChannelsConversation { provider, path } => {
                match (provider.as_str(), path.as_slice()) {
                    ("telegram", _) => "Telegram chat".to_string(),
                    ("imessage", [handle]) => format!("iMessage {handle}"),
                    _ => with_path(format!("{} channel", channel_provider_name(provider)), path),
                }
            }
            Self::ProjectEventFeedback { project } => in_project(project, "event feedback"),
            Self::Operator => "Operator".to_string(),
            Self::OperatorTransport { provider } => {
                format!("Operator · {}", channel_provider_name(provider))
            }
            Self::Executors => "Executors".to_string(),
            Self::Executor { name } => workspace("Executor", Some(name)),
            Self::ExecutorLease { name } => format!("Executor {name} / lease"),
            Self::Requests => "Requests".to_string(),
            Self::Request { id } => workspace("Request", Some(handle_label(id).as_str())),
            Self::Grants => "Grants".to_string(),
            Self::Grant { id } => workspace("Grant", Some(id)),
            Self::Models => "Models".to_string(),
            Self::ModelsCatalog => "Models catalog".to_string(),
            Self::ModelsDecide => "Models decide".to_string(),
            Self::ModelsEmbed => "Models embed".to_string(),
            Self::ModelsComplete => "Models complete".to_string(),
            Self::ModelsImage => "Models image".to_string(),
            Self::ModelsSpeak => "Models speak".to_string(),
            Self::ModelsAccounts => "Models accounts".to_string(),
            Self::ModelsAccount { id } => workspace("Models account", Some(id)),
            Self::ModelsUsage => "Models usage".to_string(),
            Self::ModelsSpend => "Models spend".to_string(),
            Self::ModelsLadder => "Models ladder".to_string(),
            Self::ModelsSelection => "Models selection".to_string(),
            Self::ModelsEmbeddings => "Models embeddings".to_string(),
            Self::ModelsSessions => "Models sessions".to_string(),
            Self::ModelsSession { id } => workspace("Models session", Some(id)),
            Self::ModelsClients => "Models clients".to_string(),
            Self::ModelsClient { id } => workspace("Models client", Some(id)),
            Self::ModelsClientMessages { id } => workspace("Models client inbox", Some(id)),
            Self::Inference => "Inference".to_string(),
            Self::InferenceProfiles => "Inference profiles".to_string(),
            Self::InferenceProfile { id } => workspace("Inference profile", Some(id)),
            Self::InferenceDeployments => "Inference deployments".to_string(),
            Self::InferenceDeployment { id } => workspace("Inference deployment", Some(id)),
            Self::InferencePools => "Inference pools".to_string(),
            Self::InferencePoolHardware { pool } => format!("Inference pool {pool} / hardware"),
            Self::InferenceRequests => "Inference requests".to_string(),
            Self::InferenceModels => "Inference models".to_string(),
            Self::InferenceModel { name } => workspace("Inference model", Some(name)),
            Self::InferenceModelFiles { name } => format!("Inference model {name} / files"),
            Self::InferenceVerifications => "Inference verifications".to_string(),
            Self::InferenceVerification { id } => workspace("Inference verification", Some(id)),
            Self::InferenceFit => "Inference fit".to_string(),
            Self::InferenceTemplates => "Inference templates".to_string(),
            Self::InferenceTemplate { id } => workspace("Inference template", Some(id)),
            Self::InferenceGenerations => "Inference generations".to_string(),
            Self::InferenceGeneration { id } => workspace("Inference generation", Some(id)),
            Self::InferenceRuns => "Inference runs".to_string(),
            Self::InferenceRun { id } => format!("Inference run {id}"),
            Self::Bug => "Bug".to_string(),
            Self::Rebuilds => "Rebuild ledger".to_string(),
            Self::Rebuild { id } => workspace("Rebuild", Some(id)),
            Self::Reporters => "Reporters".to_string(),
            Self::Reporter { name } => workspace("Reporter", Some(name)),
            Self::Help => "Help".to_string(),
            Self::SearchWeb => "Web search".to_string(),
            Self::WorkspaceSearch => "Search".to_string(),
            Self::StoredSearch { id } => format!("Search #{id}"),
            Self::Searches => "Searches".to_string(),
            Self::Mcp { server, resource } => match (server, resource) {
                (Some(server), Some(resource)) => format!("MCP {server} / {resource}"),
                (Some(server), None) => format!("MCP {server}"),
                (None, Some(resource)) => format!("MCP / {resource}"),
                (None, None) => "MCP".to_string(),
            },

            Self::Project { project } | Self::ProjectMessages { project } => key(project),
            Self::ProjectMessage { project, id } => {
                in_project(project, format!("message {}", handle_label(id)))
            }
            Self::ProjectSettings { project } => in_project(project, "settings"),
            Self::ProjectSettingsSection { project, section } => {
                in_project(project, format!("settings / {section}"))
            }
            Self::ProjectPreferences { project } => in_project(project, "preferences"),
            Self::ProjectIssues { project } => in_project(project, "issues"),
            Self::ProjectThreads { project } => in_project(project, "threads"),
            Self::ProjectPosts { project } => in_project(project, "posts"),
            Self::ProjectTenets { project } => in_project(project, "tenets"),
            Self::ProjectTenet { project, key } => {
                if !key.is_empty() && key.bytes().all(|byte| byte.is_ascii_digit()) {
                    in_project(project, format!("tenet #{key}"))
                } else {
                    in_project(project, format!("tenet {key}"))
                }
            }
            Self::ProjectAll { project } => in_project(project, "all"),
            Self::ProjectHome { project } => in_project(project, "home"),
            Self::ProjectHeadlines { project } => in_project(project, "headlines"),
            Self::ProjectNotices { project } => in_project(project, "notices"),
            Self::ProjectPages { project } => in_project(project, "pages"),
            Self::ProjectCodemap { project } => in_project(project, "codemap"),
            Self::ProjectImpact { project } => in_project(project, "impact"),
            Self::ProjectMap { project } => in_project(project, "map"),
            Self::ProjectQueue { project } => in_project(project, "queue"),
            Self::ProjectCheckResults { project, revision } => {
                in_project(project, format!("checks {revision}"))
            }
            Self::ProjectCheckObservation { project, handle } => {
                in_project(project, format!("check {}", handle_label(handle)))
            }
            Self::ProjectCheckRequest { project, id } => {
                in_project(project, format!("check request {}", handle_label(id)))
            }
            Self::ProjectRequest { project, id } => {
                in_project(project, format!("request {}", handle_label(id)))
            }
            Self::ProjectVcsDiff { project } => in_project(project, "vcs diff"),
            Self::ProjectVcsAncestry { project } => in_project(project, "vcs ancestry"),
            Self::ProjectVcsLog { project } => in_project(project, "vcs log"),
            Self::ProjectVcsBlame { project } => in_project(project, "vcs blame"),
            Self::ExecutionOutput { owner } => {
                let parent = owner.parent().label(ctx);
                match owner.item() {
                    Some(item) => format!("{parent} / item {item} output"),
                    None => format!("{parent} output"),
                }
            }
            Self::ProjectTerminal { project, slug } => in_project(project, slug),
            Self::ProjectBrowser { project, slug } => {
                in_project(project, format!("browser {slug}"))
            }
            Self::ProjectBrowserNetworkRequest {
                project,
                slug,
                request_id,
            } => in_project(project, format!("browser {slug} / request {request_id}")),
            Self::ProjectPreviews { project } => in_project(project, "previews"),
            Self::ProjectPullRequests { project } => in_project(project, "pull requests"),
            Self::ProjectMetrics { project } => in_project(project, "metrics"),
            Self::ProjectMetric { project, name } => in_project(project, format!("metric {name}")),
            Self::ProjectRoadmaps { project } => in_project(project, "roadmaps"),
            Self::ProjectRoadmap { project, slug } => {
                in_project(project, format!("roadmap {slug}"))
            }
            Self::ProjectChannels { project } => in_project(project, "channels"),
            Self::ProjectLinearChannel { project } => in_project(project, "Linear"),
            Self::ProjectLinearSession { project, number } => {
                in_project(project, format!("Linear session {number}"))
            }
            Self::ProjectSymbols { project, symbol } => in_project(project, symbol_leaf(symbol)),
            Self::ProjectSearch { project } => in_project(project, "search"),
            Self::ProjectReferences { project } => in_project(project, "references"),
            Self::ProjectReference { project, name } => {
                in_project(project, format!("reference {name}"))
            }
            Self::ProjectSkills { project } => in_project(project, "skills"),
            Self::ProjectSkill {
                project,
                skill_id,
                path,
            } => with_path(in_project(project, format!("skill {skill_id}")), path),
            Self::ProjectWorkflows { project } => in_project(project, "workflows"),
            Self::ProjectWorkflow {
                project,
                workflow_id,
            } => in_project(project, format!("workflow {workflow_id}")),
            Self::ProjectServices { project } => in_project(project, "services"),
            Self::ProjectService { project, service } => {
                in_project(project, format!("service {service}"))
            }
            Self::ProjectServiceStatus { project, service } => {
                in_project(project, format!("service {service} / status"))
            }
            Self::ProjectServiceLog { project, service } => {
                in_project(project, format!("service {service} / log"))
            }
            Self::ProjectPublish { project } => in_project(project, "publications"),
            Self::ProjectPublication { project, id } => {
                in_project(project, format!("publication {id}"))
            }
            Self::ProjectPublicationLegLog {
                project,
                id,
                target,
                leg,
            } => in_project(project, format!("publication {id} / {target} {leg} log")),
            Self::ProjectRoutes { project } => in_project(project, "routes"),
            Self::ProjectRoute { project, route_id } => {
                in_project(project, format!("route {route_id}"))
            }
            Self::ProjectRouteHistory { project, route_id } => {
                in_project(project, format!("route {route_id} / history"))
            }
            Self::ProjectRouteHistoryEntry {
                project,
                route_id,
                seq,
            } => in_project(project, format!("route {route_id} / history {seq}")),
            Self::ProjectEvents { project } => in_project(project, "events"),
            Self::ProjectEvent { project, id } => in_project(project, format!("event {id}")),
            Self::ProjectEventEndpoints { project } => in_project(project, "event endpoints"),
            Self::ProjectEventEndpoint { project, name } => {
                in_project(project, format!("event endpoint {name}"))
            }
            Self::ProjectEventDelivery { project, name, id } => {
                in_project(project, format!("event endpoint {name} / delivery {id}"))
            }
            Self::ProjectResponses { project } => in_project(project, "responses"),
            Self::ProjectResponse {
                project,
                response_id,
            } => in_project(project, format!("response {response_id}")),
            Self::ProjectResponseHistory {
                project,
                response_id,
            } => in_project(project, format!("response {response_id} / history")),
            Self::ProjectResponseHistoryEntry {
                project,
                response_id,
                seq,
            } => in_project(project, format!("response {response_id} / history {seq}")),
            Self::ProjectAgents { project } => in_project(project, "agents"),
            Self::ProjectAgent { project, agent_id } => {
                in_project(project, format!("agent {agent_id}"))
            }
            Self::ProjectAddons { project } => in_project(project, "addons"),
            Self::ProjectAddon { project, addon_id } => {
                in_project(project, format!("addon {addon_id}"))
            }
            Self::ProjectActions { project } => in_project(project, "actions"),
            Self::ProjectAction { project, action_id } => {
                in_project(project, format!("action {action_id}"))
            }

            Self::ProjectImages { project, scope } => {
                format!("{} / images", scope_base(project, scope))
            }
            Self::ProjectImage { project, reference } => attachment(project, reference, "image"),
            Self::ProjectAttachments { project, scope } => {
                format!("{} / attachments", scope_base(project, scope))
            }
            Self::ProjectAttachment { project, reference } => {
                attachment(project, reference, "attachment")
            }

            Self::Issue { project, number }
            | Self::IssueMessages { project, number }
            | Self::Changed { project, number } => issue(project, *number),
            Self::IssueComments { project, number } => in_issue(project, *number, "comments"),
            Self::IssueComment {
                project,
                number,
                comment_seq,
            } => in_issue(project, *number, format!("comment {comment_seq}")),
            Self::IssueExecutions { project, number } => in_issue(project, *number, "executions"),
            Self::IssuePreview { project, number } => in_issue(project, *number, "preview"),
            Self::IssueExecution {
                project,
                number,
                exec_seq,
            } => in_issue(project, *number, format!("execution {exec_seq}")),

            Self::Thread { project, home, .. }
            | Self::ThreadDb { project, home }
            | Self::ThreadDbSchema { project, home }
            | Self::ThreadDbTable { project, home, .. }
            | Self::ThreadDbRow { project, home, .. }
            | Self::ThreadServices { project, home }
            | Self::ThreadMetrics { project, home }
            | Self::ThreadService { project, home, .. }
            | Self::ThreadServiceStatus { project, home, .. }
            | Self::ThreadServiceLog { project, home, .. }
            | Self::ThreadChildren { project, home }
            | Self::ThreadQueue { project, home } => thread(project, home, &self.to_uri()),
            Self::ThreadTools { project, home } => {
                format!("{}/{} / tools", key(project), home.path())
            }
            Self::ThreadTool {
                project,
                home,
                tool,
            } => format!("{}/{} / tools / {tool}", key(project), home.path()),
            Self::ThreadScratch {
                project,
                home,
                path,
            } => {
                format!("{}/{} / {}", key(project), home.path(), scratch_leaf(path))
            }
            Self::ThreadBuckets { project, home } => {
                format!("{}/{} / buckets", key(project), home.path())
            }
            Self::ThreadBucket {
                project,
                home,
                bucket,
                path,
            } => {
                let mut label = format!("{}/{} / bucket {bucket}", key(project), home.path());
                for segment in path {
                    label.push('/');
                    label.push_str(segment);
                }
                label
            }

            Self::Node {
                project,
                number,
                exec_seq,
                node_id,
            }
            | Self::NodeChat {
                project,
                number,
                exec_seq,
                node_id,
            }
            | Self::NodeChatRaw {
                project,
                number,
                exec_seq,
                node_id,
            }
            | Self::NodeChatTurn {
                project,
                number,
                exec_seq,
                node_id,
                ..
            }
            | Self::NodeChatEvent {
                project,
                number,
                exec_seq,
                node_id,
                ..
            } => self.job(ctx, Job::node(project, *number, *exec_seq, node_id), None),
            Self::NodeArtifact {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(name.as_deref().unwrap_or("artifact").to_string()),
            ),
            Self::NodeSymbols {
                project,
                number,
                exec_seq,
                node_id,
                symbol,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(symbol_leaf(symbol)),
            ),
            Self::NodeTerminal {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(slug.clone()),
            ),
            Self::NodeRepl {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("repl {slug}")),
            ),
            Self::NodeBrowser {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("browser {slug}")),
            ),
            Self::NodeBrowserNetworkRequest {
                project,
                number,
                exec_seq,
                node_id,
                slug,
                request_id,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("browser {slug} / request {request_id}")),
            ),
            Self::NodeDiff {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "diff"),
            Self::NodeImpact {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "impact"),
            Self::NodeRebase {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "rebase"),
            Self::NodeUpstreamSync {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "upstream-sync"),
            Self::NodePreview {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "preview"),
            Self::NodeMetrics {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "metrics"),
            Self::NodeTasks {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::maybe_task(project, *number, *exec_seq, node_id, task_name),
                Some("tasks".to_string()),
            ),
            Self::NodeAgentCalls {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "agent calls"),
            Self::NodeWakes {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "wakes"),
            Self::NodeChecks {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "checks"),
            Self::NodeCheckRequests {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(
                ctx,
                project,
                *number,
                *exec_seq,
                node_id,
                "open check requests",
            ),
            Self::NodeBatches {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "batches"),
            Self::NodeBatch {
                project,
                number,
                exec_seq,
                node_id,
                request_id,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("batch {}", handle_label(request_id))),
            ),
            Self::NodeCalls {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "calls"),
            Self::NodeCall {
                project,
                number,
                exec_seq,
                node_id,
                call,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("call {call}")),
            ),
            Self::NodeWrite {
                project,
                number,
                exec_seq,
                node_id,
                write_id,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("write {}", handle_label(write_id))),
            ),
            Self::NodeScratch {
                project,
                number,
                exec_seq,
                node_id,
                path,
            } => self.node_leaf(
                ctx,
                project,
                *number,
                *exec_seq,
                node_id,
                &scratch_leaf(path),
            ),
            Self::NodeTools {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "tools"),
            Self::NodeTool {
                project,
                number,
                exec_seq,
                node_id,
                tool,
            } => self.node_leaf(
                ctx,
                project,
                *number,
                *exec_seq,
                node_id,
                &format!("tools / {tool}"),
            ),
            Self::NodeQuestions {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "questions"),
            Self::NodeQuestion {
                project,
                number,
                exec_seq,
                node_id,
                ..
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "question"),
            Self::ThreadQuestions { project, home } => {
                self.node_leaf(ctx, project, 0, 0, &home.session_coordinate(), "questions")
            }
            Self::ThreadQuestion { project, home, .. } => {
                self.node_leaf(ctx, project, 0, 0, &home.session_coordinate(), "question")
            }
            Self::NodePermissions {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "permissions"),
            Self::NodePermission {
                project,
                number,
                exec_seq,
                node_id,
                ..
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "permission"),
            Self::NodeMessages {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "messages"),
            Self::NodeProgress {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "progress"),
            Self::NodeEras {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "eras"),
            Self::NodeEra {
                project,
                number,
                exec_seq,
                node_id,
                era_seq,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("era {era_seq}")),
            ),
            Self::NodePages {
                project,
                number,
                exec_seq,
                node_id,
            } => self.node_leaf(ctx, project, *number, *exec_seq, node_id, "pages"),
            Self::NodePage {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("page {name}")),
            ),
            Self::NodePageLog {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => self.job(
                ctx,
                Job::node(project, *number, *exec_seq, node_id),
                Some(format!("page {name} / log")),
            ),
            Self::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            }
            | Self::TaskChat {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            }
            | Self::TaskChatRaw {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            }
            | Self::TaskChatTurn {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                ..
            }
            | Self::TaskChatEvent {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                ..
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                None,
            ),
            Self::TaskArtifact {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(name.as_deref().unwrap_or("artifact").to_string()),
            ),
            Self::TaskTerminal {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(slug.clone()),
            ),
            Self::TaskBrowser {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(format!("browser {slug}")),
            ),
            Self::TaskBrowserNetworkRequest {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
                request_id,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(format!("browser {slug} / request {request_id}")),
            ),
            Self::TaskBatches {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("batches".to_string()),
            ),
            Self::TaskBatch {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                request_id,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(format!("batch {}", handle_label(request_id))),
            ),
            Self::TaskCalls {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("calls".to_string()),
            ),
            Self::TaskCall {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                call,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(format!("call {call}")),
            ),
            Self::TaskWrite {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                write_id,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some(format!("write {}", handle_label(write_id))),
            ),
            Self::TaskChecks {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("checks".to_string()),
            ),
            Self::TaskCheckRequests {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("open check requests".to_string()),
            ),
            Self::TaskPermissions {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("permissions".to_string()),
            ),
            Self::TaskPermission {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                ..
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("permission".to_string()),
            ),
            Self::TaskQuestions {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("questions".to_string()),
            ),
            Self::TaskQuestion {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                ..
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("question".to_string()),
            ),
            Self::TaskMessages {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::task(project, *number, *exec_seq, node_id, task_name),
                Some("messages".to_string()),
            ),
            Self::JobTodos {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::maybe_task(project, *number, *exec_seq, node_id, task_name),
                Some("todos".to_string()),
            ),
            Self::JobSearch {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::maybe_task(project, *number, *exec_seq, node_id, task_name),
                Some("search".to_string()),
            ),
            Self::NodeSearches {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::maybe_task(project, *number, *exec_seq, node_id, task_name),
                Some("searches".to_string()),
            ),
            Self::HomeFeed {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::maybe_task(project, *number, *exec_seq, node_id, task_name),
                Some("feed".to_string()),
            ),
            Self::NodeRelevant {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => self.job(
                ctx,
                Job::maybe_task(project, *number, *exec_seq, node_id, task_name),
                Some("relevant".to_string()),
            ),
        }
    }

    fn node_leaf(
        &self,
        ctx: &LabelContext,
        project: &str,
        number: i32,
        exec_seq: i32,
        node_id: &str,
        leaf: &str,
    ) -> String {
        self.job(
            ctx,
            Job::node(project, number, exec_seq, node_id),
            Some(leaf.to_string()),
        )
    }

    fn job(&self, ctx: &LabelContext, job: Job<'_>, leaf: Option<String>) -> String {
        match NodeAddress::new(job.number, job.exec_seq, job.node_id) {
            NodeAddress::Thread { home } => thread(job.project, &home, &self.to_uri()),
            NodeAddress::Node {
                number, node_id, ..
            } => {
                let mut label = in_issue(
                    job.project,
                    number,
                    ctx.node_label.as_deref().unwrap_or(node_id),
                );
                if let Some(task) = job.task {
                    label.push_str(" / ");
                    label.push_str(ctx.task_label.as_deref().unwrap_or(task));
                }
                if let Some(leaf) = leaf {
                    label.push_str(" / ");
                    label.push_str(&leaf);
                }
                label
            }
        }
    }
}

#[cfg(test)]
mod tests;

fn scratch_leaf(path: &[String]) -> String {
    if path.is_empty() {
        "scratch".to_string()
    } else {
        format!("scratch/{}", path.join("/"))
    }
}
