use cairn_uri::{LibraryKind, ResourceKind};

use cairn_core::models::SearchContentType;

#[derive(Debug, Clone, PartialEq)]
pub enum Coverage {
    Indexed(SearchContentType),
    NotIndexed(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    ProjectFiles,
    Library(LibraryKind),
    HelpPages,
    CommitMessages,
    OfferedCatalogItems,
    NodeScratch,
    AppLogs,
    Web,
}

impl Source {
    pub fn all() -> Vec<Source> {
        let mut all = vec![Source::ProjectFiles, Source::HelpPages];
        all.extend(LibraryKind::ALL.into_iter().map(Source::Library));
        all.extend([
            Source::CommitMessages,
            Source::OfferedCatalogItems,
            Source::NodeScratch,
            Source::AppLogs,
            Source::Web,
        ]);
        all
    }
}

const LISTING: &str = "A listing of items, each indexed at its own address.";
const LIVE_STATE: &str = "Machine state read live; it has no authored text.";
const REPO_VIEW: &str = "A view computed from the repository (diff, log, blame, symbols); its files are indexed as `file`.";
const ACTION: &str = "An action or write endpoint; there is nothing to read.";
const TRANSIENT_OUTPUT: &str =
    "Terminal, browser, batch and service output, pruned after the process exits.";
const SECRET: &str = "Credential-bearing.";
const SEARCH: &str = "The search itself.";
const LIBRARY_HISTORY: &str =
    "Firing and invocation records written by the machine, not authored text.";
const RAW_TRANSCRIPT: &str =
    "The provider's raw stream behind a transcript that is indexed as `chat_turn`.";
const CHAT_EVENT: &str = "One event inside a turn; search addresses the turn, as `chat_turn`.";
const PERMISSION: &str = "A tool call's input JSON; the transcript records what was done.";
const ERAS: &str = "Generated summaries of transcripts that are indexed as `chat_turn`.";
const BINARY: &str =
    "Binary content whose name and hash alone are too thin to index; it is read at its issue.";
const LIVE_DB: &str =
    "Live application rows read with SQL; their authored text is indexed under its own kinds.";
const BUCKET: &str = "Bucket bytes and their listings: storage, not authored text; a bucket's text is grepped at its own address.";
const CHECK_FAILURES: &str = "Per-run check rows repeat failures; cairn/10227 tracks search by deduplicated failure signature.";

pub fn coverage(kind: ResourceKind) -> Coverage {
    use Coverage::{Indexed, NotIndexed};
    use SearchContentType as T;
    match kind {
        ResourceKind::Issue => Indexed(T::Issue),
        ResourceKind::IssueComment => Indexed(T::Comment),
        ResourceKind::Post => Indexed(T::Post),
        ResourceKind::PostComment => Indexed(T::PostComment),
        ResourceKind::ProjectTenet => Indexed(T::Tenet),
        ResourceKind::NodeArtifact | ResourceKind::TaskArtifact => Indexed(T::Artifact),
        ResourceKind::NodeChat
        | ResourceKind::NodeChatTurn
        | ResourceKind::TaskChat
        | ResourceKind::TaskChatTurn => Indexed(T::Event),
        ResourceKind::ProjectMessage => Indexed(T::Message),
        ResourceKind::ThreadDbRow => Indexed(T::ThreadRow),
        ResourceKind::Help => Indexed(T::Help),
        ResourceKind::Skill => Indexed(T::Skill),
        ResourceKind::Agent => Indexed(T::Agent),
        ResourceKind::Addon => Indexed(T::Addon),
        ResourceKind::Workflow => Indexed(T::Workflow),
        ResourceKind::Response => Indexed(T::Response),
        ResourceKind::Route => Indexed(T::Route),

        ResourceKind::ThreadBuckets | ResourceKind::ThreadBucket => NotIndexed(BUCKET),
        ResourceKind::NodeScratch | ResourceKind::ThreadScratch => {
            NotIndexed("Ephemeral scratch, including private files; read at its own address.")
        }

        ResourceKind::Thread => Indexed(T::Thread),
        ResourceKind::ThreadQuestion
        | ResourceKind::NodeQuestion
        | ResourceKind::TaskQuestion => Indexed(T::Question),
        ResourceKind::Request => Indexed(T::Request),
        ResourceKind::ProjectRequest => NotIndexed(TRANSIENT_OUTPUT),
        ResourceKind::ProjectNotices => Indexed(T::Notice),
        ResourceKind::ProjectCheckObservation => NotIndexed(CHECK_FAILURES),

        ResourceKind::ProjectSkill => Indexed(T::Skill),
        ResourceKind::ProjectAgent => Indexed(T::Agent),
        ResourceKind::ProjectAddon => Indexed(T::Addon),
        ResourceKind::ProjectWorkflow => Indexed(T::Workflow),
        ResourceKind::ProjectResponse => Indexed(T::Response),
        ResourceKind::ProjectRoute => Indexed(T::Route),
        ResourceKind::RouteHistory
        | ResourceKind::RouteHistoryEntry
        | ResourceKind::ProjectRouteHistory
        | ResourceKind::ProjectRouteHistoryEntry
        | ResourceKind::ResponseHistory
        | ResourceKind::ResponseHistoryEntry
        | ResourceKind::ProjectResponseHistory
        | ResourceKind::ProjectResponseHistoryEntry => NotIndexed(LIBRARY_HISTORY),
        ResourceKind::PackItem => NotIndexed(
            "An item a pack offers; once installed it is indexed at its library address.",
        ),
        ResourceKind::Action | ResourceKind::ProjectAction => NotIndexed(
            "A command template and its schemas, with no authored prose beyond its name.",
        ),

        ResourceKind::Project
        | ResourceKind::Projects
        | ResourceKind::ProjectIssues
        | ResourceKind::Posts
        | ResourceKind::ProjectPosts
        | ResourceKind::ProjectTenets
        | ResourceKind::ProjectHome
        | ResourceKind::ProjectCheckResults
        | ResourceKind::ProjectImages
        | ResourceKind::ProjectAttachments
        | ResourceKind::ProjectMessages
        | ResourceKind::ProjectMetrics
        | ResourceKind::ProjectRoadmaps
        | ResourceKind::ProjectPullRequests
        | ResourceKind::ProjectThreads
        | ResourceKind::ThreadChildren
        | ResourceKind::ThreadDb
        | ResourceKind::ThreadDbTable
        | ResourceKind::ThreadServices
        | ResourceKind::ThreadTools
        | ResourceKind::NodeTools
        | ResourceKind::ThreadMetrics
        | ResourceKind::ThreadQuestions
        | ResourceKind::IssueExecutions
        | ResourceKind::IssueMessages
        | ResourceKind::IssueComments
        | ResourceKind::Node
        | ResourceKind::NodeMetrics
        | ResourceKind::NodeMessages
        | ResourceKind::Task
        | ResourceKind::TaskMessages
        | ResourceKind::HomeFeed
        | ResourceKind::NodeTasks
        | ResourceKind::NodeCheckRequests
        | ResourceKind::NodeCalls
        | ResourceKind::TaskCalls
        | ResourceKind::NodeBatches
        | ResourceKind::TaskBatches
        | ResourceKind::TaskCheckRequests
        | ResourceKind::NodeQuestions
        | ResourceKind::NodePermissions
        | ResourceKind::TaskPermissions
        | ResourceKind::TaskQuestions
        | ResourceKind::Requests
        | ResourceKind::Skills
        | ResourceKind::ProjectSkills
        | ResourceKind::Packs
        | ResourceKind::Pack
        | ResourceKind::ProjectReferences
        | ResourceKind::NodeEras
        | ResourceKind::ProjectPages
        | ResourceKind::NodePages
        | ResourceKind::Workflows
        | ResourceKind::ProjectWorkflows
        | ResourceKind::ProjectServices
        | ResourceKind::Routes
        | ResourceKind::ProjectRoutes
        | ResourceKind::ProjectEvents
        | ResourceKind::ProjectEventEndpoints
        | ResourceKind::WorkspaceEvents
        | ResourceKind::Responses
        | ResourceKind::ProjectResponses
        | ResourceKind::Agents
        | ResourceKind::ProjectAgents
        | ResourceKind::Addons
        | ResourceKind::ProjectAddons
        | ResourceKind::Actions
        | ResourceKind::ProjectActions => NotIndexed(LISTING),

        ResourceKind::ProjectQueue
        | ResourceKind::ProjectMap
        | ResourceKind::ProjectCheckRequest
        | ResourceKind::ProjectPreviews
        | ResourceKind::ThreadQueue
        | ResourceKind::ThreadService
        | ResourceKind::ThreadTool
        | ResourceKind::NodeTool
        | ResourceKind::ThreadServiceStatus
        | ResourceKind::IssueExecution
        | ResourceKind::IssuePreview
        | ResourceKind::NodePreview
        | ResourceKind::NodeProgress
        | ResourceKind::NodeAgentCalls
        | ResourceKind::NodeWakes
        | ResourceKind::NodeChecks
        | ResourceKind::TaskChecks
        | ResourceKind::Dev
        | ResourceKind::DevDb
        | ResourceKind::DevPid
        | ResourceKind::Channels
        | ResourceKind::ChannelsProvider
        | ResourceKind::ProjectChannels
        | ResourceKind::ProjectLinearChannel
        | ResourceKind::Operator
        | ResourceKind::OperatorTransport
        | ResourceKind::Executors
        | ResourceKind::Executor
        | ResourceKind::ExecutorLease
        | ResourceKind::Models
        | ResourceKind::ModelsCatalog
        | ResourceKind::ModelsUsage
        | ResourceKind::ModelsSpend
        | ResourceKind::ModelsLadder
        | ResourceKind::ModelsSelection
        | ResourceKind::ModelsEmbeddings
        | ResourceKind::ModelsSessions
        | ResourceKind::ModelsSession
        | ResourceKind::Inference
        | ResourceKind::InferenceProfiles
        | ResourceKind::InferenceDeployments
        | ResourceKind::InferenceDeployment
        | ResourceKind::InferencePools
        | ResourceKind::InferenceRequests
        | ResourceKind::InferenceModels
        | ResourceKind::InferenceModel
        | ResourceKind::InferenceProfile
        | ResourceKind::InferenceVerifications
        | ResourceKind::InferenceVerification
        | ResourceKind::InferenceModelFiles
        | ResourceKind::InferencePoolHardware
        | ResourceKind::InferenceFit
        | ResourceKind::InferenceTemplates
        | ResourceKind::InferenceTemplate
        | ResourceKind::InferenceGenerations
        | ResourceKind::InferenceGeneration
        | ResourceKind::InferenceRuns
        | ResourceKind::InferenceRun
        | ResourceKind::Rebuilds
        | ResourceKind::Rebuild
        | ResourceKind::Reporters
        | ResourceKind::Reporter
        | ResourceKind::NodePage
        | ResourceKind::ProjectService
        | ResourceKind::ProjectServiceStatus
        | ResourceKind::ProjectPublication
        | ResourceKind::ProjectEventFeedback
        | ResourceKind::Mcp
        | ResourceKind::Settings
        | ResourceKind::SettingsSection
        | ResourceKind::ProjectSettings
        | ResourceKind::ProjectSettingsSection => NotIndexed(LIVE_STATE),
        ResourceKind::ProjectMetric => NotIndexed(
            "Readings are numbers read live; what a metric measures is written in its issue and thread, which are indexed.",
        ),
        ResourceKind::ProjectPreferences => NotIndexed(
            "One short text per project, already in every agent's system prompt.",
        ),
        ResourceKind::ProjectRoadmap => NotIndexed(
            "A project has few roadmaps, listed at its collection; the issues their slices hold are indexed.",
        ),
        ResourceKind::ProjectLinearSession => NotIndexed(
            "What was said reaches the bound thread as messages, which are indexed.",
        ),
        ResourceKind::ProjectHeadlines => {
            NotIndexed("Headlines are thread-database rows, indexed as `thread_row`.")
        }
        ResourceKind::ProjectAll => NotIndexed(
            "Write-only: each notice sent here is one event-log fact, read under the project's events.",
        ),
        ResourceKind::ThreadDbSchema => {
            NotIndexed("A schema, not authored text; the rows are indexed as `thread_row`.")
        }
        ResourceKind::JobTodos => {
            NotIndexed("Working state whose substance lands in transcripts, artifacts and issues.")
        }
        ResourceKind::Label | ResourceKind::Labels => {
            NotIndexed("A label's name; issues are indexed with their labels.")
        }
        ResourceKind::ProjectReference => {
            NotIndexed("A reference checkout outside the project, read by its absolute path.")
        }
        ResourceKind::ModelsClientMessages => {
            NotIndexed("An enrolled outside client's inbox, private to that client.")
        }
        ResourceKind::ChannelsConversation => NotIndexed(
            "Text from external senders, held back until the channels thread settles a visibility rule.",
        ),
        ResourceKind::ProjectEvent
        | ResourceKind::ProjectEventDelivery
        | ResourceKind::WorkspaceEvent => {
            NotIndexed("An inbound payload from outside, fenced as untrusted content.")
        }
        ResourceKind::Logs => NotIndexed("Machine noise that can carry secrets."),
        ResourceKind::SearchWeb => NotIndexed("The open web, searched live."),

        ResourceKind::ProjectCodemap
        | ResourceKind::ProjectImpact
        | ResourceKind::NodeImpact
        | ResourceKind::NodeRelevant
        | ResourceKind::ProjectVcsDiff
        | ResourceKind::ProjectVcsAncestry
        | ResourceKind::ProjectVcsLog
        | ResourceKind::ProjectVcsBlame
        | ResourceKind::Changed
        | ResourceKind::NodeDiff
        | ResourceKind::NodeSymbols
        | ResourceKind::ProjectSymbols => NotIndexed(REPO_VIEW),

        ResourceKind::NodeRebase
        | ResourceKind::NodeUpstreamSync
        | ResourceKind::NodeWrite
        | ResourceKind::TaskWrite
        | ResourceKind::ModelsDecide
        | ResourceKind::ModelsEmbed
        | ResourceKind::ModelsComplete
        | ResourceKind::ModelsImage
        | ResourceKind::ModelsSpeak
        | ResourceKind::Bug
        | ResourceKind::ProjectPublish => NotIndexed(ACTION),

        ResourceKind::ExecutionOutput
        | ResourceKind::ProjectTerminal
        | ResourceKind::ProjectBrowser
        | ResourceKind::ProjectBrowserNetworkRequest
        | ResourceKind::ThreadServiceLog
        | ResourceKind::NodeTerminal
        | ResourceKind::NodeBrowser
        | ResourceKind::NodeBrowserNetworkRequest
        | ResourceKind::TaskTerminal
        | ResourceKind::TaskBrowser
        | ResourceKind::TaskBrowserNetworkRequest
        | ResourceKind::NodeCall
        | ResourceKind::TaskCall
        | ResourceKind::NodeBatch
        | ResourceKind::TaskBatch
        | ResourceKind::NodePageLog
        | ResourceKind::ProjectServiceLog
        | ResourceKind::ProjectPublicationLegLog => NotIndexed(TRANSIENT_OUTPUT),
        ResourceKind::NodeRepl => {
            NotIndexed("Code and its output; the prose around it is in the transcript.")
        }

        ResourceKind::Grants
        | ResourceKind::Grant
        | ResourceKind::ModelsAccounts
        | ResourceKind::ModelsAccount
        | ResourceKind::ModelsClients
        | ResourceKind::ModelsClient
        | ResourceKind::DevLaunchTicket
        | ResourceKind::ProjectEventEndpoint => NotIndexed(SECRET),

        ResourceKind::NodeChatRaw | ResourceKind::TaskChatRaw => NotIndexed(RAW_TRANSCRIPT),
        ResourceKind::NodeChatEvent | ResourceKind::TaskChatEvent => NotIndexed(CHAT_EVENT),
        ResourceKind::NodePermission | ResourceKind::TaskPermission => NotIndexed(PERMISSION),
        ResourceKind::NodeEra => NotIndexed(ERAS),
        ResourceKind::ProjectImage | ResourceKind::ProjectAttachment => NotIndexed(BINARY),
        ResourceKind::Db => Indexed(T::DbTable),
        ResourceKind::DbTable | ResourceKind::DbRow => NotIndexed(LIVE_DB),
        ResourceKind::JobSearch | ResourceKind::ProjectSearch | ResourceKind::WorkspaceSearch => {
            NotIndexed(SEARCH)
        }
        ResourceKind::Searches | ResourceKind::NodeSearches | ResourceKind::StoredSearch => {
            NotIndexed(LISTING)
        }
    }
}

pub fn source_coverage(source: Source) -> Coverage {
    use Coverage::NotIndexed;
    match source {
        Source::ProjectFiles => Coverage::Indexed(SearchContentType::File),
        Source::Library(kind) => Coverage::Indexed(super::sources::library::content_type(kind)),
        Source::HelpPages => Coverage::Indexed(SearchContentType::Help),
        Source::CommitMessages => NotIndexed(
            "Grep them exactly with `cairn:@/vcs/log?grep=`; ranked commit search needs a decision on which branches.",
        ),
        Source::OfferedCatalogItems => {
            NotIndexed("Offered, not in force; read the catalog to browse it.")
        }
        Source::NodeScratch => NotIndexed("Working space, deleted when its owner resolves."),
        Source::AppLogs => NotIndexed("Machine noise that can carry secrets."),
        Source::Web => NotIndexed(
            "Searched live; kept search records retain result URLs, but provider text is not indexed.",
        ),
    }
}
