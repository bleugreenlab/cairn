//! What search covers: every kind of thing an agent can read, classified.
//!
//! [`coverage`] answers, for every [`ResourceKind`] in the contract registry,
//! whether search finds it and as which content type, or why it does not.
//! [`source_coverage`] does the same for the readable things outside that
//! registry: project files, library definitions, help pages and the rest.
//!
//! Both are `match`es with no wildcard arm, so adding a `ResourceKind` (or a
//! [`Source`]) fails to compile here until someone decides how search covers
//! it. That is the same guarantee the label and surface tables get in
//! `cairn-uri`; it needs no test of its own.
//!
//! The database's tables are classified separately, by
//! [`super::catalog::SEARCH_CATALOG`]: the catalog answers "is this stored
//! text indexed", this inventory answers "can an agent find this address".

use cairn_uri::{LibraryKind, ResourceKind};

use crate::models::SearchContentType;

/// How search covers one kind of readable thing.
#[derive(Debug, Clone, PartialEq)]
pub enum Coverage {
    /// Search returns it, as this content type.
    Indexed(SearchContentType),
    /// Search does not return it; the reason is one sentence.
    NotIndexed(&'static str),
}

/// Readable things that are not resource kinds of the contract registry.
/// Docs and AGENTS.md are project files and need no line of their own.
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
    /// Every source, for the tests.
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
const REPO_VIEW: &str =
    "A view computed from the repository (diff, log, blame, symbols); its files are indexed as `file`.";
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
/// Stored text whose kind the successor of cairn/9032 settles: questions,
/// threads, operator run requests and resource notices.
const STORED_TEXT_FOLLOWUP: &str =
    "Stored text whose search kind is settled by the stored-text follow-up of cairn/9032.";
const BUCKET: &str = "Bucket bytes and their listings: storage, not authored text; a bucket's text is grepped at its own address.";
const CHECK_FAILURES: &str = "Check failure text, findable once the check-failure follow-up of cairn/9032 indexes it by failure signature.";

/// Every resource kind's coverage. Adding a `ResourceKind` breaks the build
/// here until it has a line; there is deliberately no wildcard arm.
pub fn coverage(kind: ResourceKind) -> Coverage {
    use Coverage::{Indexed, NotIndexed};
    use SearchContentType as T;
    match kind {
        // Indexed.
        ResourceKind::Issue => Indexed(T::Issue),
        ResourceKind::IssueComment => Indexed(T::Comment),
        ResourceKind::Post => Indexed(T::Post),
        ResourceKind::PostComment => Indexed(T::PostComment),
        ResourceKind::ProjectTenet => Indexed(T::Tenet),
        ResourceKind::NodeArtifact | ResourceKind::TaskArtifact => Indexed(T::Artifact),
        // A turn that cannot be addressed falls back to its conversation.
        ResourceKind::NodeChat
        | ResourceKind::NodeChatTurn
        | ResourceKind::TaskChat
        | ResourceKind::TaskChatTurn => Indexed(T::Event),
        ResourceKind::ProjectMessage => Indexed(T::Message),
        ResourceKind::ThreadDbRow => Indexed(T::ThreadRow),
        ResourceKind::Help => Indexed(T::Help),
        ResourceKind::Skill => Indexed(T::Skill),
        ResourceKind::Agent => Indexed(T::Agent),
        ResourceKind::Recipe => Indexed(T::Recipe),
        ResourceKind::Workflow => Indexed(T::Workflow),
        ResourceKind::Response => Indexed(T::Response),
        ResourceKind::Route => Indexed(T::Route),

        ResourceKind::ThreadBuckets | ResourceKind::ThreadBucket => NotIndexed(BUCKET),

        // Stored text settled by follow-ups.
        ResourceKind::Thread
        | ResourceKind::ThreadQuestion
        | ResourceKind::NodeQuestion
        | ResourceKind::TaskQuestion
        | ResourceKind::Request
        | ResourceKind::ProjectRequest
        | ResourceKind::ProjectNotices => NotIndexed(STORED_TEXT_FOLLOWUP),
        ResourceKind::ProjectCheckObservation => NotIndexed(CHECK_FAILURES),

        // Library definitions at a project address, and their records.
        // A project's definitions in force are addressed through the project.
        ResourceKind::ProjectSkill => Indexed(T::Skill),
        ResourceKind::ProjectAgent => Indexed(T::Agent),
        ResourceKind::ProjectRecipe => Indexed(T::Recipe),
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

        // Listings.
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
        | ResourceKind::ProjectPullRequests
        | ResourceKind::ProjectThreads
        | ResourceKind::ThreadChildren
        | ResourceKind::ThreadDb
        | ResourceKind::ThreadDbTable
        | ResourceKind::ThreadServices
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
        | ResourceKind::Recipes
        | ResourceKind::ProjectRecipes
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
        | ResourceKind::Actions
        | ResourceKind::ProjectActions => NotIndexed(LISTING),

        // Live machine state.
        ResourceKind::ProjectQueue
        | ResourceKind::ProjectMap
        | ResourceKind::ProjectCheckRequest
        | ResourceKind::ProjectPreviews
        | ResourceKind::ThreadQueue
        | ResourceKind::ThreadService
        | ResourceKind::ThreadServiceStatus
        | ResourceKind::IssueExecution
        | ResourceKind::IssuePreview
        | ResourceKind::NodePreview
        | ResourceKind::NodeProgress
        | ResourceKind::NodeCalls
        | ResourceKind::NodeWakes
        | ResourceKind::NodeChecks
        | ResourceKind::TaskChecks
        | ResourceKind::Dev
        | ResourceKind::DevDb
        | ResourceKind::DevPid
        | ResourceKind::Channels
        | ResourceKind::ChannelsProvider
        | ResourceKind::Operator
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
        | ResourceKind::ProjectSettings => NotIndexed(LIVE_STATE),
        ResourceKind::ProjectMetric => NotIndexed(
            "Readings are numbers read live; what a metric measures is written in its issue and thread, which are indexed.",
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
        ResourceKind::JobTodos => NotIndexed(
            "Working state whose substance lands in transcripts, artifacts and issues.",
        ),
        ResourceKind::Label | ResourceKind::Labels => {
            NotIndexed("A label's name; issues are indexed with their labels.")
        }
        ResourceKind::ProjectReference => NotIndexed(
            "A reference checkout outside the project, read by its absolute path.",
        ),
        ResourceKind::OperatorMessage => NotIndexed(
            "Private to its sender, who reads it at cairn://operator.",
        ),
        ResourceKind::ModelsClientMessages => NotIndexed(
            "An enrolled outside client's inbox, private to that client.",
        ),
        ResourceKind::ChannelsConversation => NotIndexed(
            "Text from external senders, held back until the channels thread settles a visibility rule.",
        ),
        ResourceKind::ProjectEvent
        | ResourceKind::ProjectEventDelivery
        | ResourceKind::WorkspaceEvent => NotIndexed(
            "An inbound payload from outside, fenced as untrusted content.",
        ),
        ResourceKind::Logs => NotIndexed("Machine noise that can carry secrets."),
        ResourceKind::SearchWeb => NotIndexed("The open web, searched live."),

        // Views of the repository.
        ResourceKind::ProjectCodemap
        | ResourceKind::ProjectVcsDiff
        | ResourceKind::ProjectVcsAncestry
        | ResourceKind::ProjectVcsLog
        | ResourceKind::ProjectVcsBlame
        | ResourceKind::Changed
        | ResourceKind::NodeDiff
        | ResourceKind::NodeSymbols
        | ResourceKind::ProjectSymbols => NotIndexed(REPO_VIEW),

        // Actions.
        ResourceKind::NodeRebase
        | ResourceKind::NodeWrite
        | ResourceKind::TaskWrite
        | ResourceKind::ModelsDecide
        | ResourceKind::ModelsEmbed
        | ResourceKind::ModelsComplete
        | ResourceKind::ModelsImage
        | ResourceKind::ModelsSpeak
        | ResourceKind::Bug
        | ResourceKind::ProjectPublish => NotIndexed(ACTION),

        // Transient output.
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
        | ResourceKind::NodeBatch
        | ResourceKind::TaskBatch
        | ResourceKind::NodePageLog
        | ResourceKind::ProjectServiceLog
        | ResourceKind::ProjectPublicationLegLog => NotIndexed(TRANSIENT_OUTPUT),
        ResourceKind::NodeRepl => NotIndexed(
            "Code and its output; the prose around it is in the transcript.",
        ),

        // Credentials.
        ResourceKind::Grants
        | ResourceKind::Grant
        | ResourceKind::ModelsAccounts
        | ResourceKind::ModelsAccount
        | ResourceKind::ModelsClients
        | ResourceKind::ModelsClient
        | ResourceKind::DevLaunchTicket
        | ResourceKind::ProjectEventEndpoint => NotIndexed(SECRET),

        // Specific reasons.
        ResourceKind::NodeChatRaw | ResourceKind::TaskChatRaw => NotIndexed(RAW_TRANSCRIPT),
        ResourceKind::NodeChatEvent | ResourceKind::TaskChatEvent => NotIndexed(CHAT_EVENT),
        ResourceKind::NodePermission | ResourceKind::TaskPermission => NotIndexed(PERMISSION),
        ResourceKind::NodeEra => NotIndexed(ERAS),
        ResourceKind::ProjectImage | ResourceKind::ProjectAttachment => NotIndexed(BINARY),
        ResourceKind::Db | ResourceKind::DbTable | ResourceKind::DbRow => NotIndexed(LIVE_DB),
        ResourceKind::JobSearch | ResourceKind::ProjectSearch | ResourceKind::WorkspaceSearch => {
            NotIndexed(SEARCH)
        }
        // A kept search is a ranked list of addresses, each indexed at its own.
        ResourceKind::Searches | ResourceKind::NodeSearches | ResourceKind::StoredSearch => {
            NotIndexed(LISTING)
        }
    }
}

/// Every source outside the contract registry's coverage. Exhaustive like
/// [`coverage`].
pub fn source_coverage(source: Source) -> Coverage {
    use Coverage::NotIndexed;
    match source {
        Source::ProjectFiles => Coverage::Indexed(SearchContentType::File),
        Source::Library(kind) => {
            Coverage::Indexed(super::sources::library::content_type(kind))
        }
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

#[cfg(test)]
mod tests;
