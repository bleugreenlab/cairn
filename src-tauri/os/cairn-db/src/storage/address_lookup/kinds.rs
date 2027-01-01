use cairn_uri::ResourceKind as K;

use super::steps::*;
use super::{KeyStep, Lookup};

macro_rules! rec {
    ($($step:ident),+ $(; $($alternative:ident),+)? $(,)?) => {{
        static CHAIN: &[&KeyStep] = &[$(&$step),+];
        static ALTERNATIVES: &[&KeyStep] = &[$($(&$alternative),+)?];
        Lookup::Record { chain: CHAIN, alternatives: ALTERNATIVES }
    }};
}

macro_rules! thread_then {
    ($($step:ident),* $(,)?) => {{
        static THEN: &[&KeyStep] = &[$(&$step),*];
        Lookup::Thread { then: THEN }
    }};
}

macro_rules! node_then {
    ($($last:ident),+) => {
        rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER, EXECUTION_BY_SEQ, NODE_JOB_BY_SEGMENT, $($last),+)
    };
}

macro_rules! task_then {
    ($($last:ident),*) => {
        rec!(
            PROJECT_BY_KEY,
            ISSUE_BY_NUMBER,
            EXECUTION_BY_SEQ,
            NODE_JOB_BY_SEGMENT,
            TASK_JOB_BY_SEGMENT
            $(, $last)*
        )
    };
}

const FILE: &str = "a pack, workspace or project definition file, found by its file name";
const VCS: &str =
    "the jj object store, keyed by full commit id; a short id is canonicalized at the edge";
const LIVE: &str = "a live process or session the orchestrator holds, keyed in memory";
const FACET: &str = "the model-access facet's in-memory state, keyed by id";
const VIEW: &str = "a view composed from other records, each reached by its own address";
const SEARCH: &str = "a search over the index, not one record";

pub fn lookup(kind: K) -> Lookup {
    match kind {
        K::Project => rec!(PROJECT_BY_KEY),
        K::Issue => rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER),
        K::IssueExecution => {
            rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER, EXECUTION_BY_SEQ)
        }
        K::IssueComment => rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER, COMMENT_BY_SEQ),
        K::Node => rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER, EXECUTION_BY_SEQ, NODE_JOB_BY_SEGMENT),
        K::Task => task_then!(),
        K::NodeChatTurn => node_then!(TURN_BY_SEQUENCE),
        K::NodeChatEvent => node_then!(RUN_BY_SEQ, EVENT_BY_RUN_SEQUENCE),
        K::TaskChatTurn => task_then!(TURN_BY_SEQUENCE),
        K::TaskChatEvent => task_then!(RUN_BY_SEQ, EVENT_BY_RUN_SEQUENCE),
        K::NodeArtifact | K::NodePage => node_then!(ARTIFACT_HEAD),
        K::TaskArtifact => task_then!(ARTIFACT_HEAD),
        K::NodeEra => node_then!(ERA_BY_SEQ),
        K::NodeBatch => rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER, EXECUTION_BY_SEQ, NODE_JOB_BY_SEGMENT, RUN_BATCH_BY_NUMBER; RUN_BATCH_BY_ID, DETACHED_BATCH_BY_ID),
        K::TaskBatch => rec!(PROJECT_BY_KEY, ISSUE_BY_NUMBER, EXECUTION_BY_SEQ, NODE_JOB_BY_SEGMENT, TASK_JOB_BY_SEGMENT, RUN_BATCH_BY_NUMBER; RUN_BATCH_BY_ID, DETACHED_BATCH_BY_ID),
        K::NodeCall => node_then!(TOOL_CALL_BY_NUMBER),
        K::TaskCall => task_then!(TOOL_CALL_BY_NUMBER),
        K::NodeWrite => node_then!(WRITE_BY_CALLBACK),
        K::TaskWrite => task_then!(WRITE_BY_CALLBACK),
        K::NodeQuestion => node_then!(QUESTION_BY_SEGMENT),
        K::TaskQuestion => task_then!(QUESTION_BY_SEGMENT),
        K::NodePermission => node_then!(PERMISSION_BY_SEGMENT),
        K::TaskPermission => task_then!(PERMISSION_BY_SEGMENT),
        K::ExecutionOutput => rec!(EXECUTION_OUTPUT_HEAD),
        K::NodeTerminal => node_then!(JOB_TERMINAL_BY_SLUG),
        K::TaskTerminal => task_then!(JOB_TERMINAL_BY_SLUG),
        K::NodeRepl => node_then!(JOB_REPL_BY_SLUG),
        K::NodeBrowser => node_then!(JOB_BROWSER_BY_SLUG),
        K::TaskBrowser => task_then!(JOB_BROWSER_BY_SLUG),
        K::ProjectTerminal => rec!(PROJECT_BY_KEY, PROJECT_TERMINAL_BY_SLUG),
        K::ProjectBrowser => rec!(PROJECT_BY_KEY, PROJECT_BROWSER_BY_SLUG),
        K::Thread => thread_then!(),
        K::ThreadQuestion => thread_then!(THREAD_SESSION_JOB, QUESTION_BY_SEGMENT),
        K::ThreadService => thread_then!(THREAD_SERVICE_HEAD, THREAD_SERVICE_BY_VERSION),
        K::ProjectMessage => rec!(MESSAGE_BY_NUMBER; MESSAGE_BY_ID),
        K::Request => rec!(OPERATOR_REQUEST_BY_NUMBER; OPERATOR_REQUEST_BY_ID),
        K::ProjectCheckRequest => rec!(PROJECT_BY_KEY, CHECK_REQUEST_BY_NUMBER; CHECK_REQUEST_BY_ID),
        K::ProjectCheckObservation => {
            rec!(PROJECT_BY_KEY, CHECK_OBSERVATION_BY_NUMBER; CHECK_OBSERVATION_BY_ID, CHECK_OBSERVATION_BY_HANDLE)
        }
        K::ProjectTenet => rec!(PROJECT_BY_KEY, TENET_BY_NUMBER; TENET_BY_SLUG),
        K::ProjectMetric => rec!(PROJECT_BY_KEY, METRIC_BY_NAME),
        K::ProjectRoadmap => rec!(PROJECT_BY_KEY, ROADMAP_BY_SLUG),
        K::ProjectLinearSession => rec!(PROJECT_BY_KEY, LINEAR_SESSION_BY_NUMBER),
        K::ProjectImage => rec!(PROJECT_BY_KEY, IMAGE_BY_ORDINAL),
        K::ProjectAttachment => rec!(PROJECT_BY_KEY, ATTACHMENT_BY_ORDINAL),
        K::ProjectPublication => rec!(PROJECT_BY_KEY, PUBLICATION_BY_ID),
        K::RouteHistoryEntry => rec!(ROUTE_FIRING_BY_SEQ),
        K::ProjectRouteHistoryEntry => rec!(PROJECT_BY_KEY, ROUTE_FIRING_BY_SEQ),
        K::ResponseHistoryEntry => rec!(RESPONSE_INVOCATION_BY_SEQ),
        K::ProjectResponseHistoryEntry => {
            rec!(PROJECT_BY_KEY, RESPONSE_INVOCATION_BY_SEQ)
        }
        K::ProjectEvent => rec!(PROJECT_BY_KEY, FACT_BY_ID),
        K::WorkspaceEvent => rec!(FACT_BY_ID),
        K::ProjectEventEndpoint => rec!(PROJECT_BY_KEY, INGRESS_ENDPOINT_BY_NAME),
        K::ProjectEventDelivery => rec!(
            PROJECT_BY_KEY,
            INGRESS_EVENT_BY_ID,
            FACT_BY_ID,
        ),
        K::StoredSearch => rec!(STORED_SEARCH_BY_ID),
        K::Post => rec!(POST_BY_ID),
        K::PostComment => rec!(POST_BY_ID, POST_COMMENT_BY_ID),
        K::Label => rec!(LABEL_BY_ID),
        K::Rebuild => rec!(REBUILD_BY_ID),
        K::Grant => rec!(GRANT_BY_ID),
        K::ModelsClient => rec!(MODELS_CLIENT_BY_ID),
        K::InferenceDeployment => rec!(INFERENCE_DEPLOYMENT_BY_ID),
        K::InferenceProfile => rec!(INFERENCE_PROFILE_BY_ID),
        K::InferenceVerification => rec!(INFERENCE_VERIFICATION_BY_ID),
        K::InferenceModel => rec!(INFERENCE_MODEL_BY_NAME),
        K::InferenceGeneration => rec!(INFERENCE_GENERATION_BY_ID),
        K::InferenceRun => rec!(INFERENCE_RUN_BY_ID),

        K::Projects
        | K::Searches
        | K::NodeSearches
        | K::ProjectIssues
        | K::Posts
        | K::ProjectPosts
        | K::ProjectTenets
        | K::ProjectQueue
        | K::ProjectHeadlines
        | K::ProjectImages
        | K::ProjectAttachments
        | K::ProjectMessages
        | K::ProjectPreviews
        | K::ProjectPullRequests
        | K::ProjectMetrics
        | K::ProjectRoadmaps
        | K::ProjectChannels
        | K::ProjectLinearChannel
        | K::ProjectThreads
        | K::ThreadChildren
        | K::ThreadQueue
        | K::ThreadDbTable
        | K::ThreadTools
        | K::NodeTools
        | K::ThreadServices
        | K::ThreadMetrics
        | K::ThreadQuestions
        | K::ThreadBuckets
        | K::IssueExecutions
        | K::IssueMessages
        | K::IssueComments
        | K::NodeChat
        | K::NodeChatRaw
        | K::NodeMessages
        | K::NodeMetrics
        | K::TaskChat
        | K::TaskChatRaw
        | K::TaskMessages
        | K::JobTodos
        | K::HomeFeed
        | K::NodeTasks
        | K::NodeAgentCalls
        | K::NodeWakes
        | K::NodeChecks
        | K::NodeCheckRequests
        | K::NodeCalls
        | K::TaskCalls
        | K::NodeBatches
        | K::TaskBatches
        | K::TaskChecks
        | K::TaskCheckRequests
        | K::NodeQuestions
        | K::NodePermissions
        | K::TaskPermissions
        | K::TaskQuestions
        | K::DbTable
        | K::Channels
        | K::Executors
        | K::Requests
        | K::Grants
        | K::ModelsAccounts
        | K::ModelsSessions
        | K::ModelsClients
        | K::ModelsClientMessages
        | K::InferenceProfiles
        | K::InferenceDeployments
        | K::InferencePools
        | K::InferenceRequests
        | K::InferenceModels
        | K::InferenceVerifications
        | K::InferenceTemplates
        | K::InferenceGenerations
        | K::InferenceRuns
        | K::Rebuilds
        | K::Reporters
        | K::Skills
        | K::ProjectSkills
        | K::Packs
        | K::ProjectReferences
        | K::Labels
        | K::NodeEras
        | K::ProjectPages
        | K::NodePages
        | K::Workflows
        | K::ProjectWorkflows
        | K::ProjectServices
        | K::ProjectPublish
        | K::Routes
        | K::RouteHistory
        | K::ProjectRoutes
        | K::ProjectRouteHistory
        | K::ProjectEvents
        | K::ProjectEventEndpoints
        | K::WorkspaceEvents
        | K::Responses
        | K::ResponseHistory
        | K::ProjectResponses
        | K::ProjectResponseHistory
        | K::Agents
        | K::ProjectAgents
        | K::Addons
        | K::ProjectAddons
        | K::Actions
        | K::ProjectActions => Lookup::Collection,

        K::Skill
        | K::ProjectSkill
        | K::Pack
        | K::PackItem
        | K::ProjectReference
        | K::Workflow
        | K::ProjectWorkflow
        | K::Agent
        | K::ProjectAgent
        | K::Addon
        | K::ProjectAddon
        | K::Action
        | K::ProjectAction
        | K::Route
        | K::ProjectRoute
        | K::Response
        | K::ProjectResponse
        | K::Reporter => Lookup::Computed(FILE),
        K::ProjectVcsDiff
        | K::ProjectVcsAncestry
        | K::ProjectVcsLog
        | K::ProjectVcsBlame
        | K::ProjectCheckResults
        | K::Changed
        | K::NodeDiff
        | K::NodeImpact
        | K::NodeRelevant
        | K::ProjectImpact
        | K::NodeRebase
        | K::NodeUpstreamSync => Lookup::Computed(VCS),
        K::ProjectBrowserNetworkRequest
        | K::NodeBrowserNetworkRequest
        | K::TaskBrowserNetworkRequest
        | K::ThreadServiceStatus
        | K::ThreadServiceLog
        | K::ProjectService
        | K::ProjectServiceStatus
        | K::ProjectServiceLog
        | K::NodePageLog
        | K::ProjectPublicationLegLog
        | K::Executor
        | K::ExecutorLease
        | K::Dev
        | K::DevDb
        | K::DevPid
        | K::DevLaunchTicket
        | K::Logs
        | K::ChannelsProvider
        | K::ChannelsConversation
        | K::OperatorTransport => Lookup::Computed(LIVE),
        K::Models
        | K::ModelsCatalog
        | K::ModelsDecide
        | K::ModelsEmbed
        | K::ModelsComplete
        | K::ModelsImage
        | K::ModelsSpeak
        | K::ModelsAccount
        | K::ModelsUsage
        | K::ModelsSpend
        | K::ModelsLadder
        | K::ModelsSelection
        | K::ModelsEmbeddings
        | K::ModelsSession
        | K::Inference
        | K::InferenceModelFiles
        | K::InferencePoolHardware
        | K::InferenceFit => Lookup::Computed(FACET),
        K::InferenceTemplate => {
            Lookup::Computed("the pinned inference templates, held in memory by id")
        }
        K::ProjectRequest => Lookup::Computed(
            "a request's lifecycle gathered by its correlation id across the project, local and checks stores; each store is probed by its own key",
        ),
        K::ThreadTool | K::NodeTool => Lookup::Computed(
            "the scoped tool definition by durable owner identity and tool name",
        ),
        K::NodeScratch | K::ThreadScratch => Lookup::Computed(
            "the owner's last synced scratch head, listed or read at the decoded path",
        ),
        K::ThreadBucket => Lookup::Computed(
            "the thread's live bucket by name (`buckets`, one live name per thread), then the head of the path's binding chain (`bucket_objects`, one head per path), or the live paths beneath it when nothing is bound there",
        ),
        K::DbRow | K::ThreadDbRow => Lookup::Computed(
            "a row of the table the address names, by that table's primary key; db_rows refuses any other column",
        ),
        K::Db | K::ThreadDb | K::ThreadDbSchema => {
            Lookup::Computed("the database's own catalog")
        }
        K::ProjectPreferences => {
            Lookup::Computed("the preferences columns of the project's own row, by project key")
        }
        K::ProjectSettingsSection => Lookup::Computed(
            "the section's columns of the project's own row, by project key",
        ),
        K::ProjectCodemap
        | K::ProjectMap
        | K::ProjectHome
        | K::ProjectNotices
        | K::ProjectAll
        | K::IssuePreview
        | K::NodePreview
        | K::NodeProgress
        | K::ProjectEventFeedback
        | K::Operator
        | K::Settings
        | K::SettingsSection
        | K::ProjectSettings
        | K::Bug
        | K::Help
        | K::Mcp => Lookup::Computed(VIEW),
        K::JobSearch
        | K::ProjectSearch
        | K::WorkspaceSearch
        | K::SearchWeb
        | K::NodeSymbols
        | K::ProjectSymbols => Lookup::Computed(SEARCH),
    }
}
