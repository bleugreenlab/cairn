use crate::{CairnResource, NodeAddress, ThreadHome};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize),
    serde(rename_all = "lowercase")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum LibrarySurfaceKind {
    Action,
    Addon,
    Agent,
    Response,
    Route,
    Skill,
    Workflow,
}

/// A view an address opens. With the `serde` feature this is the object
/// `{"surface": <kebab-case variant>, ...fields}`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize),
    serde(tag = "surface", rename_all = "kebab-case")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum Surface {
    ExecutionOutput {
        owner: crate::OutputOwner,
        uri: String,
    },
    /// The project's issue list.
    ProjectIssues {
        project: String,
    },
    /// The project's metrics catalog.
    ProjectMetrics {
        project: String,
    },
    /// The readings, alerts, and predictions for a project metric.
    ProjectMetric {
        project: String,
        name: String,
    },
    /// The project's roadmaps.
    ProjectRoadmaps {
        project: String,
    },
    /// One roadmap: its goal, status and slices.
    ProjectRoadmap {
        project: String,
        slug: String,
    },
    /// The project's thread list.
    ProjectThreads {
        project: String,
    },
    /// The project's Home tab: its root thread's chat.
    ProjectHome {
        project: String,
    },
    /// The project's Tenets tab, which renders every tenet in full.
    ProjectTenets {
        project: String,
    },
    /// The project's promoted pages.
    ProjectPages {
        project: String,
    },
    ProjectTerminal {
        project: String,
        slug: String,
    },
    ProjectBrowser {
        project: String,
        slug: String,
    },
    /// The posts timeline, focused on `post` when one is named. `project` is
    /// the timeline's project when the address names one; otherwise the
    /// frontend resolves it (the reader's project, or the post's own).
    Posts {
        project: Option<String>,
        post: Option<i64>,
    },
    IssueOverview {
        project: String,
        number: i32,
    },
    NodeChat {
        project: String,
        number: i32,
        exec: i32,
        node: String,
    },
    NodeDiff {
        project: String,
        number: i32,
        exec: i32,
        node: String,
    },
    /// A node's output; `name: None` is its latest.
    NodeArtifact {
        project: String,
        number: i32,
        exec: i32,
        node: String,
        name: Option<String>,
    },
    NodeTerminal {
        project: String,
        number: i32,
        exec: i32,
        node: String,
        slug: String,
    },
    NodeBrowser {
        project: String,
        number: i32,
        exec: i32,
        node: String,
        slug: String,
    },
    TaskChat {
        project: String,
        number: i32,
        exec: i32,
        node: String,
        task: String,
    },
    ThreadChat {
        project: String,
        home: ThreadHome,
    },
    /// A thread on its Tenets facet, where its proposals are answered.
    ThreadTenets {
        project: String,
        home: ThreadHome,
    },
    /// One thread-owned page, rendered as a facet of the thread.
    ThreadPage {
        project: String,
        home: ThreadHome,
        page: String,
    },
    /// Settings, scoped to `project` when the address names one.
    Settings {
        project: Option<String>,
        section: Option<crate::SettingsSection>,
    },
    /// The notification center's operator requests, focused on `request` when
    /// one is named.
    Requests {
        request: Option<String>,
    },
    /// The build center beside the notification bell: builds of Cairn itself,
    /// opened onto `rebuild` when one is named.
    Builds {
        rebuild: Option<String>,
    },
    Library {
        kind: LibrarySurfaceKind,
        name: Option<String>,
        project: Option<String>,
    },
    /// Library › Browse, focused on `pack` when one is named.
    Packs {
        pack: Option<String>,
    },
    /// The fleet pane, focused on `machine` when one is named.
    Fleet {
        machine: Option<String>,
    },
    Logs,
    /// The application database, browsed read-only.
    Database,
    /// A stored image renders where it is cited and has no view of its own.
    Inline,
    /// No dedicated view: a pane showing what reading `uri` returns.
    Read {
        uri: String,
    },
}

const THREAD_TENETS: &str = "tenets";

impl CairnResource {
    pub fn surface(&self) -> Surface {
        match self {
            Self::Posts => Surface::Posts {
                project: None,
                post: None,
            },
            Self::Post { id } => Surface::Posts {
                project: None,
                post: Some(*id),
            },
            Self::PostComment { post_id, .. } => Surface::Posts {
                project: None,
                post: Some(*post_id),
            },
            Self::Settings => Surface::Settings {
                project: None,
                section: None,
            },
            Self::SettingsSection { section } => Surface::Settings {
                project: None,
                section: Some(*section),
            },
            Self::Packs => Surface::Packs { pack: None },
            Self::Pack { pack_id } => Surface::Packs {
                pack: Some(pack_id.clone()),
            },
            Self::Requests => Surface::Requests { request: None },
            Self::Request { id } => Surface::Requests {
                request: Some(id.clone()),
            },
            Self::Rebuilds => Surface::Builds { rebuild: None },
            Self::Rebuild { id } => Surface::Builds {
                rebuild: Some(id.clone()),
            },
            Self::Executors => Surface::Fleet { machine: None },
            Self::Executor { name } | Self::ExecutorLease { name } => Surface::Fleet {
                machine: Some(name.clone()),
            },
            Self::ModelsAccounts | Self::ModelsAccount { .. } => Surface::Settings {
                project: None,
                section: Some(crate::SettingsSection::Accounts),
            },
            Self::Inference => Surface::Settings {
                project: None,
                section: Some(crate::SettingsSection::Inference),
            },
            Self::Logs => Surface::Logs,
            Self::Db => Surface::Database,
            Self::Actions => library(LibrarySurfaceKind::Action, None, None),
            Self::Action { action_id } => {
                library(LibrarySurfaceKind::Action, Some(action_id), None)
            }
            Self::ProjectActions { project } => {
                library(LibrarySurfaceKind::Action, None, Some(project))
            }
            Self::ProjectAction { project, action_id } => {
                library(LibrarySurfaceKind::Action, Some(action_id), Some(project))
            }
            Self::Addons => library(LibrarySurfaceKind::Addon, None, None),
            Self::Addon { addon_id } => library(LibrarySurfaceKind::Addon, Some(addon_id), None),
            Self::ProjectAddons { project } => {
                library(LibrarySurfaceKind::Addon, None, Some(project))
            }
            Self::ProjectAddon { project, addon_id } => {
                library(LibrarySurfaceKind::Addon, Some(addon_id), Some(project))
            }
            Self::Agents => library(LibrarySurfaceKind::Agent, None, None),
            Self::Agent { agent_id } => library(LibrarySurfaceKind::Agent, Some(agent_id), None),
            Self::ProjectAgents { project } => {
                library(LibrarySurfaceKind::Agent, None, Some(project))
            }
            Self::ProjectAgent { project, agent_id } => {
                library(LibrarySurfaceKind::Agent, Some(agent_id), Some(project))
            }
            Self::Responses => library(LibrarySurfaceKind::Response, None, None),
            Self::Response { response_id } => {
                library(LibrarySurfaceKind::Response, Some(response_id), None)
            }
            Self::ProjectResponses { project } => {
                library(LibrarySurfaceKind::Response, None, Some(project))
            }
            Self::ProjectResponse {
                project,
                response_id,
            } => library(
                LibrarySurfaceKind::Response,
                Some(response_id),
                Some(project),
            ),
            Self::Routes => library(LibrarySurfaceKind::Route, None, None),
            Self::Route { route_id } => library(LibrarySurfaceKind::Route, Some(route_id), None),
            Self::ProjectRoutes { project } => {
                library(LibrarySurfaceKind::Route, None, Some(project))
            }
            Self::ProjectRoute { project, route_id } => {
                library(LibrarySurfaceKind::Route, Some(route_id), Some(project))
            }
            Self::Skills => library(LibrarySurfaceKind::Skill, None, None),
            Self::Skill { skill_id, path } if path.is_empty() => {
                library(LibrarySurfaceKind::Skill, Some(skill_id), None)
            }
            Self::ProjectSkills { project } => {
                library(LibrarySurfaceKind::Skill, None, Some(project))
            }
            Self::ProjectSkill {
                project,
                skill_id,
                path,
            } if path.is_empty() => {
                library(LibrarySurfaceKind::Skill, Some(skill_id), Some(project))
            }
            Self::Workflows => library(LibrarySurfaceKind::Workflow, None, None),
            Self::Workflow { workflow_id } => {
                library(LibrarySurfaceKind::Workflow, Some(workflow_id), None)
            }
            Self::ProjectWorkflows { project } => {
                library(LibrarySurfaceKind::Workflow, None, Some(project))
            }
            Self::ProjectWorkflow {
                project,
                workflow_id,
            } => library(
                LibrarySurfaceKind::Workflow,
                Some(workflow_id),
                Some(project),
            ),
            Self::Projects
            | Self::PackItem { .. }
            | Self::Skill { .. }
            | Self::Labels
            | Self::Label { .. }
            | Self::RouteHistory { .. }
            | Self::RouteHistoryEntry { .. }
            | Self::WorkspaceEvents
            | Self::WorkspaceEvent { .. }
            | Self::ResponseHistory { .. }
            | Self::ResponseHistoryEntry { .. }
            | Self::DbTable { .. }
            | Self::DbRow { .. }
            | Self::Dev
            | Self::DevDb
            | Self::DevPid
            | Self::DevLaunchTicket
            | Self::Channels
            | Self::ChannelsProvider { .. }
            | Self::ChannelsConversation { .. }
            | Self::ProjectEventFeedback { .. }
            | Self::Operator
            | Self::OperatorTransport { .. }
            | Self::Grants
            | Self::Grant { .. }
            | Self::Models
            | Self::ModelsCatalog
            | Self::ModelsDecide
            | Self::ModelsEmbed
            | Self::ModelsComplete
            | Self::ModelsImage
            | Self::ModelsSpeak
            | Self::ModelsUsage
            | Self::ModelsSpend
            | Self::ModelsLadder
            | Self::ModelsSelection
            | Self::ModelsEmbeddings
            | Self::ModelsSessions
            | Self::ModelsSession { .. }
            | Self::ModelsClients
            | Self::ModelsClient { .. }
            | Self::ModelsClientMessages { .. }
            | Self::InferenceProfiles
            | Self::InferenceProfile { .. }
            | Self::InferenceDeployments
            | Self::InferenceDeployment { .. }
            | Self::InferencePools
            | Self::InferencePoolHardware { .. }
            | Self::InferenceRequests
            | Self::InferenceModels
            | Self::InferenceModel { .. }
            | Self::InferenceModelFiles { .. }
            | Self::InferenceVerifications
            | Self::InferenceVerification { .. }
            | Self::InferenceFit
            | Self::InferenceTemplates
            | Self::InferenceTemplate { .. }
            | Self::InferenceGenerations
            | Self::InferenceGeneration { .. }
            | Self::InferenceRuns
            | Self::InferenceRun { .. }
            | Self::Reporters
            | Self::Reporter { .. }
            | Self::Bug
            | Self::Help
            | Self::SearchWeb
            | Self::WorkspaceSearch
            | Self::StoredSearch { .. }
            | Self::Searches
            | Self::Mcp { .. } => self.read(),

            Self::Project { project }
            | Self::ProjectMessages { project }
            | Self::ProjectIssues { project } => Surface::ProjectIssues {
                project: project.clone(),
            },
            Self::ProjectMetrics { project } => Surface::ProjectMetrics {
                project: project.clone(),
            },
            Self::ProjectMetric { project, name } => Surface::ProjectMetric {
                project: project.clone(),
                name: name.clone(),
            },
            Self::ProjectRoadmaps { project } => Surface::ProjectRoadmaps {
                project: project.clone(),
            },
            Self::ProjectRoadmap { project, slug } => Surface::ProjectRoadmap {
                project: project.clone(),
                slug: slug.clone(),
            },
            Self::ProjectThreads { project } => Surface::ProjectThreads {
                project: project.clone(),
            },
            Self::ProjectTenets { project } | Self::ProjectTenet { project, .. } => {
                Surface::ProjectTenets {
                    project: project.clone(),
                }
            }
            Self::ProjectPages { project } => Surface::ProjectPages {
                project: project.clone(),
            },
            Self::ProjectPosts { project } => Surface::Posts {
                project: Some(project.clone()),
                post: None,
            },
            Self::ProjectSettings { project } | Self::ProjectPreferences { project } => {
                Surface::Settings {
                    project: Some(project.clone()),
                    section: None,
                }
            }
            Self::ProjectSettingsSection { project, section } => Surface::Settings {
                project: Some(project.clone()),
                section: Some(*section),
            },
            Self::ExecutionOutput { owner } => Surface::ExecutionOutput {
                owner: owner.clone(),
                uri: owner.uri(),
            },
            Self::ProjectTerminal { project, slug } => Surface::ProjectTerminal {
                project: project.clone(),
                slug: slug.clone(),
            },
            Self::ProjectBrowser { project, slug } => Surface::ProjectBrowser {
                project: project.clone(),
                slug: slug.clone(),
            },
            Self::ProjectImage { .. } => Surface::Inline,
            Self::ProjectAll { .. }
            | Self::ProjectHome { .. }
            | Self::ProjectHeadlines { .. }
            | Self::ProjectCodemap { .. }
            | Self::ProjectImpact { .. }
            | Self::ProjectMap { .. }
            | Self::ProjectQueue { .. }
            | Self::ProjectNotices { .. }
            | Self::ProjectCheckResults { .. }
            | Self::ProjectCheckObservation { .. }
            | Self::ProjectCheckRequest { .. }
            | Self::ProjectRequest { .. }
            | Self::ProjectVcsDiff { .. }
            | Self::ProjectVcsAncestry { .. }
            | Self::ProjectVcsLog { .. }
            | Self::ProjectVcsBlame { .. }
            | Self::ProjectBrowserNetworkRequest { .. }
            | Self::ProjectPreviews { .. }
            | Self::ProjectPullRequests { .. }
            | Self::ProjectSymbols { .. }
            | Self::ProjectSearch { .. }
            | Self::ProjectReferences { .. }
            | Self::ProjectReference { .. }
            | Self::ProjectSkill { .. }
            | Self::ProjectServices { .. }
            | Self::ProjectService { .. }
            | Self::ProjectServiceStatus { .. }
            | Self::ProjectServiceLog { .. }
            | Self::ProjectPublish { .. }
            | Self::ProjectPublication { .. }
            | Self::ProjectPublicationLegLog { .. }
            | Self::ProjectRouteHistory { .. }
            | Self::ProjectRouteHistoryEntry { .. }
            | Self::ProjectEvents { .. }
            | Self::ProjectEvent { .. }
            | Self::ProjectEventEndpoints { .. }
            | Self::ProjectEventEndpoint { .. }
            | Self::ProjectEventDelivery { .. }
            | Self::ProjectChannels { .. }
            | Self::ProjectLinearChannel { .. }
            | Self::ProjectLinearSession { .. }
            | Self::ProjectMessage { .. }
            | Self::ProjectResponseHistory { .. }
            | Self::ProjectResponseHistoryEntry { .. }
            | Self::ProjectImages { .. }
            | Self::ProjectAttachments { .. }
            | Self::ProjectAttachment { .. } => self.read(),

            Self::Issue { project, number }
            | Self::IssueMessages { project, number }
            | Self::Changed { project, number } => Surface::IssueOverview {
                project: project.clone(),
                number: *number,
            },
            Self::IssueComments { .. }
            | Self::IssueComment { .. }
            | Self::IssueExecutions { .. }
            | Self::IssueExecution { .. }
            | Self::IssuePreview { .. } => self.read(),

            Self::Thread { project, home, .. } => thread_chat(project, home.clone()),
            Self::ThreadChildren { .. }
            | Self::ThreadQueue { .. }
            | Self::ThreadDb { .. }
            | Self::ThreadDbSchema { .. }
            | Self::ThreadDbTable { .. }
            | Self::ThreadDbRow { .. }
            | Self::ThreadScratch { .. }
            | Self::ThreadTools { .. }
            | Self::ThreadTool { .. }
            | Self::ThreadServices { .. }
            | Self::ThreadMetrics { .. }
            | Self::ThreadService { .. }
            | Self::ThreadServiceStatus { .. }
            | Self::ThreadServiceLog { .. }
            | Self::ThreadBuckets { .. }
            | Self::ThreadBucket { .. }
            | Self::ThreadQuestions { .. }
            | Self::ThreadQuestion { .. } => self.read(),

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
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { home } => thread_chat(project, home),
                NodeAddress::Node { .. } => Surface::NodeChat {
                    project: project.clone(),
                    number: *number,
                    exec: *exec_seq,
                    node: node_id.clone(),
                },
            },
            Self::NodeDiff {
                project,
                number,
                exec_seq,
                node_id,
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { .. } => self.read(),
                NodeAddress::Node { .. } => Surface::NodeDiff {
                    project: project.clone(),
                    number: *number,
                    exec: *exec_seq,
                    node: node_id.clone(),
                },
            },
            Self::NodeArtifact {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { home } if name.as_deref() == Some(THREAD_TENETS) => {
                    Surface::ThreadTenets {
                        project: project.clone(),
                        home,
                    }
                }
                NodeAddress::Thread { .. } => self.read(),
                NodeAddress::Node { .. } => Surface::NodeArtifact {
                    project: project.clone(),
                    number: *number,
                    exec: *exec_seq,
                    node: node_id.clone(),
                    name: name.clone(),
                },
            },
            Self::NodeTerminal {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { .. } => self.read(),
                NodeAddress::Node { .. } => Surface::NodeTerminal {
                    project: project.clone(),
                    number: *number,
                    exec: *exec_seq,
                    node: node_id.clone(),
                    slug: slug.clone(),
                },
            },
            Self::NodeBrowser {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { .. } => self.read(),
                NodeAddress::Node { .. } => Surface::NodeBrowser {
                    project: project.clone(),
                    number: *number,
                    exec: *exec_seq,
                    node: node_id.clone(),
                    slug: slug.clone(),
                },
            },
            Self::NodePage {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { home } => Surface::ThreadPage {
                    project: project.clone(),
                    home,
                    page: name.clone(),
                },
                NodeAddress::Node { .. } => self.read(),
            },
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
            }
            | Self::TaskArtifact {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                ..
            } => match NodeAddress::new(*number, *exec_seq, node_id) {
                NodeAddress::Thread { home } => thread_chat(project, home),
                NodeAddress::Node { .. } => Surface::TaskChat {
                    project: project.clone(),
                    number: *number,
                    exec: *exec_seq,
                    node: node_id.clone(),
                    task: task_name.clone(),
                },
            },
            Self::NodeScratch { .. }
            | Self::NodeTools { .. }
            | Self::NodeTool { .. }
            | Self::NodeQuestions { .. }
            | Self::NodeQuestion { .. }
            | Self::NodePermissions { .. }
            | Self::NodePermission { .. }
            | Self::TaskPermissions { .. }
            | Self::TaskPermission { .. }
            | Self::TaskQuestions { .. }
            | Self::TaskQuestion { .. }
            | Self::NodeSymbols { .. }
            | Self::NodeRepl { .. }
            | Self::NodeBrowserNetworkRequest { .. }
            | Self::NodeImpact { .. }
            | Self::NodeRebase { .. }
            | Self::NodeUpstreamSync { .. }
            | Self::NodePreview { .. }
            | Self::NodeMetrics { .. }
            | Self::NodeTasks { .. }
            | Self::NodeAgentCalls { .. }
            | Self::NodeWakes { .. }
            | Self::NodeChecks { .. }
            | Self::NodeCheckRequests { .. }
            | Self::NodeBatches { .. }
            | Self::NodeBatch { .. }
            | Self::NodeCalls { .. }
            | Self::NodeCall { .. }
            | Self::NodeWrite { .. }
            | Self::NodeMessages { .. }
            | Self::NodeProgress { .. }
            | Self::NodeEras { .. }
            | Self::NodeEra { .. }
            | Self::NodePages { .. }
            | Self::NodePageLog { .. }
            | Self::TaskTerminal { .. }
            | Self::TaskBrowser { .. }
            | Self::TaskBrowserNetworkRequest { .. }
            | Self::TaskBatches { .. }
            | Self::TaskBatch { .. }
            | Self::TaskCalls { .. }
            | Self::TaskCall { .. }
            | Self::TaskWrite { .. }
            | Self::TaskChecks { .. }
            | Self::TaskCheckRequests { .. }
            | Self::TaskMessages { .. }
            | Self::JobTodos { .. }
            | Self::JobSearch { .. }
            | Self::NodeSearches { .. }
            | Self::HomeFeed { .. }
            | Self::NodeRelevant { .. } => self.read(),
        }
    }

    fn read(&self) -> Surface {
        Surface::Read { uri: self.to_uri() }
    }
}

fn library(kind: LibrarySurfaceKind, name: Option<&String>, project: Option<&String>) -> Surface {
    Surface::Library {
        kind,
        name: name.cloned(),
        project: project.cloned(),
    }
}

fn thread_chat(project: &str, home: ThreadHome) -> Surface {
    if home.is_root() {
        return Surface::ProjectHome {
            project: project.to_string(),
        };
    }
    Surface::ThreadChat {
        project: project.to_string(),
        home,
    }
}

#[cfg(test)]
mod tests;
