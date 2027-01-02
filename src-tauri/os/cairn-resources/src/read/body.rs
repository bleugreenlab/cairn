mod activity;
mod library;
mod live;
mod models;
mod node;
mod node_review;
mod node_work;
mod operator;
mod project;
mod services;
mod store;
mod workspace;

use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::affordance::help_page_for_kind;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;

// WHY: every awaiting arm, here and in the family modules, builds its future
// through off_frame. Awaited inline, a debug build's poll frame for this
// dispatcher grows past the served read's stack_headroom budget.
pub(super) async fn render_resource_body(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let routed_db = match resource.project_key() {
        Some(key) => orch.db.for_project(key).await,
        None => orch.db.local.clone(),
    };
    let db = &*routed_db;
    let body = match resource {
        CairnResource::ProjectVcsDiff { .. }
        | CairnResource::ProjectVcsAncestry { .. }
        | CairnResource::ProjectVcsLog { .. }
        | CairnResource::ProjectVcsBlame { .. }
        | CairnResource::Db
        | CairnResource::ThreadDb { .. }
        | CairnResource::ThreadDbSchema { .. }
        | CairnResource::ThreadDbTable { .. }
        | CairnResource::DbTable { .. }
        | CairnResource::ThreadDbRow { .. }
        | CairnResource::DbRow { .. }
        | CairnResource::Dev
        | CairnResource::DevDb
        | CairnResource::DevPid
        | CairnResource::Logs => {
            off_frame(|| store::render(orch, request, resource, params)).await?
        }
        CairnResource::Channels
        | CairnResource::ChannelsProvider { .. }
        | CairnResource::ChannelsConversation { .. }
        | CairnResource::ProjectEventFeedback { .. }
        | CairnResource::Operator
        | CairnResource::OperatorTransport { .. }
        | CairnResource::Requests
        | CairnResource::Request { .. }
        | CairnResource::Grants
        | CairnResource::Grant { .. } => {
            off_frame(|| operator::render(orch, request, resource, params)).await?
        }
        CairnResource::Inference
        | CairnResource::InferenceProfiles
        | CairnResource::InferenceDeployments
        | CairnResource::InferenceDeployment { .. }
        | CairnResource::InferencePools
        | CairnResource::InferenceRequests
        | CairnResource::InferenceModels
        | CairnResource::InferenceModel { .. }
        | CairnResource::InferenceProfile { .. }
        | CairnResource::InferenceVerifications
        | CairnResource::InferenceVerification { .. }
        | CairnResource::InferenceModelFiles { .. }
        | CairnResource::InferencePoolHardware { .. }
        | CairnResource::InferenceFit
        | CairnResource::InferenceTemplates
        | CairnResource::InferenceTemplate { .. }
        | CairnResource::InferenceGenerations
        | CairnResource::InferenceGeneration { .. }
        | CairnResource::InferenceRuns
        | CairnResource::InferenceRun { .. }
        | CairnResource::Models
        | CairnResource::ModelsCatalog
        | CairnResource::ModelsDecide
        | CairnResource::ModelsEmbed
        | CairnResource::ModelsComplete
        | CairnResource::ModelsImage
        | CairnResource::ModelsSpeak
        | CairnResource::ModelsAccounts
        | CairnResource::ModelsAccount { .. }
        | CairnResource::ModelsUsage
        | CairnResource::ModelsSpend
        | CairnResource::ModelsLadder
        | CairnResource::ModelsSelection
        | CairnResource::ModelsEmbeddings
        | CairnResource::ModelsSessions
        | CairnResource::ModelsClients
        | CairnResource::ModelsClientMessages { .. }
        | CairnResource::ModelsClient { .. }
        | CairnResource::ModelsSession { .. } => {
            off_frame(|| models::render(orch, request, resource, params)).await?
        }
        CairnResource::Executors
        | CairnResource::Executor { .. }
        | CairnResource::ExecutorLease { .. } => {
            off_frame(|| crate::read::executors::render(orch, resource, params)).await?
        }
        CairnResource::Project { .. }
        | CairnResource::ProjectNotices { .. }
        | CairnResource::ProjectIssues { .. }
        | CairnResource::Posts
        | CairnResource::Post { .. }
        | CairnResource::PostComment { .. }
        | CairnResource::ProjectPosts { .. }
        | CairnResource::ProjectTenets { .. }
        | CairnResource::ProjectTenet { .. }
        | CairnResource::ProjectAll { .. }
        | CairnResource::ProjectCodemap { .. }
        | CairnResource::ProjectMap { .. }
        | CairnResource::ProjectQueue { .. }
        | CairnResource::ProjectHome { .. }
        | CairnResource::ProjectHeadlines { .. }
        | CairnResource::ProjectThreads { .. }
        | CairnResource::Thread { .. }
        | CairnResource::ThreadChildren { .. }
        | CairnResource::ThreadQueue { .. }
        | CairnResource::ProjectCheckResults { .. }
        | CairnResource::ProjectCheckRequest { .. }
        | CairnResource::ProjectRequest { .. }
        | CairnResource::ProjectCheckObservation { .. }
        | CairnResource::ProjectImages { .. }
        | CairnResource::ProjectAttachments { .. } => {
            off_frame(|| project::render(orch, request, resource, db, params)).await?
        }
        CairnResource::Issue { .. }
        | CairnResource::IssueExecutions { .. }
        | CairnResource::IssueExecution { .. }
        | CairnResource::Node { .. }
        | CairnResource::Task { .. }
        | CairnResource::NodeChat { .. }
        | CairnResource::NodeChatRaw { .. }
        | CairnResource::NodeChatTurn { .. }
        | CairnResource::NodeChatEvent { .. }
        | CairnResource::NodeArtifact { .. }
        | CairnResource::TaskChat { .. }
        | CairnResource::TaskChatRaw { .. }
        | CairnResource::TaskChatTurn { .. }
        | CairnResource::TaskChatEvent { .. }
        | CairnResource::TaskArtifact { .. }
        | CairnResource::NodeSymbols { .. }
        | CairnResource::ProjectSymbols { .. }
        | CairnResource::NodeEras { .. }
        | CairnResource::NodeEra { .. } => {
            off_frame(|| node::render(orch, request, resource, db, params)).await?
        }
        CairnResource::JobTodos { .. }
        | CairnResource::HomeFeed { .. }
        | CairnResource::NodeTasks { .. }
        | CairnResource::NodeAgentCalls { .. }
        | CairnResource::NodeWakes { .. }
        | CairnResource::NodeChecks { .. }
        | CairnResource::NodeCheckRequests { .. }
        | CairnResource::TaskCheckRequests { .. }
        | CairnResource::NodeBatches { .. }
        | CairnResource::NodeBatch { .. }
        | CairnResource::TaskBatches { .. }
        | CairnResource::TaskBatch { .. }
        | CairnResource::NodeCalls { .. }
        | CairnResource::NodeCall { .. }
        | CairnResource::TaskCalls { .. }
        | CairnResource::TaskCall { .. }
        | CairnResource::NodeWrite { .. }
        | CairnResource::TaskWrite { .. }
        | CairnResource::TaskChecks { .. } => {
            off_frame(|| node_work::render(orch, request, resource, db, params)).await?
        }
        CairnResource::NodeQuestions { .. }
        | CairnResource::ThreadQuestions { .. }
        | CairnResource::ThreadQuestion { .. }
        | CairnResource::TaskQuestions { .. }
        | CairnResource::NodeQuestion { .. }
        | CairnResource::TaskQuestion { .. }
        | CairnResource::NodePermissions { .. }
        | CairnResource::TaskPermissions { .. }
        | CairnResource::Changed { .. }
        | CairnResource::NodeDiff { .. }
        | CairnResource::ProjectImpact { .. }
        | CairnResource::NodeImpact { .. }
        | CairnResource::NodeRelevant { .. }
        | CairnResource::NodePreview { .. }
        | CairnResource::IssuePreview { .. }
        | CairnResource::ProjectPreviews { .. }
        | CairnResource::ProjectPullRequests { .. } => {
            off_frame(|| node_review::render(orch, request, resource, db, params)).await?
        }
        CairnResource::ProjectMetrics { .. }
        | CairnResource::ProjectMetric { .. }
        | CairnResource::ProjectRoadmaps { .. }
        | CairnResource::ProjectRoadmap { .. }
        | CairnResource::ProjectChannels { .. }
        | CairnResource::ProjectLinearChannel { .. }
        | CairnResource::ProjectLinearSession { .. }
        | CairnResource::ThreadMetrics { .. }
        | CairnResource::NodeMetrics { .. }
        | CairnResource::NodeUpstreamSync { .. }
        | CairnResource::NodeRebase { .. }
        | CairnResource::ProjectMessages { .. }
        | CairnResource::ProjectMessage { .. }
        | CairnResource::IssueMessages { .. }
        | CairnResource::IssueComments { .. }
        | CairnResource::IssueComment { .. }
        | CairnResource::NodeMessages { .. }
        | CairnResource::NodeProgress { .. }
        | CairnResource::TaskMessages { .. } => {
            off_frame(|| activity::render(orch, request, resource, db, params)).await?
        }
        CairnResource::Skills
        | CairnResource::Skill { .. }
        | CairnResource::ProjectSkills { .. }
        | CairnResource::ProjectSkill { .. }
        | CairnResource::Packs
        | CairnResource::Pack { .. }
        | CairnResource::PackItem { .. }
        | CairnResource::Labels
        | CairnResource::Label { .. }
        | CairnResource::Routes
        | CairnResource::Route { .. }
        | CairnResource::RouteHistory { .. }
        | CairnResource::RouteHistoryEntry { .. }
        | CairnResource::ProjectRoutes { .. }
        | CairnResource::ProjectRoute { .. }
        | CairnResource::ProjectRouteHistory { .. }
        | CairnResource::ProjectRouteHistoryEntry { .. }
        | CairnResource::Responses
        | CairnResource::Response { .. }
        | CairnResource::ResponseHistory { .. }
        | CairnResource::ResponseHistoryEntry { .. }
        | CairnResource::ProjectResponses { .. }
        | CairnResource::ProjectResponse { .. }
        | CairnResource::ProjectResponseHistory { .. }
        | CairnResource::ProjectResponseHistoryEntry { .. }
        | CairnResource::Addons
        | CairnResource::ProjectAddons { .. }
        | CairnResource::Addon { .. }
        | CairnResource::ProjectAddon { .. }
        | CairnResource::Agents
        | CairnResource::Agent { .. }
        | CairnResource::ProjectAgents { .. }
        | CairnResource::ProjectAgent { .. }
        | CairnResource::Actions
        | CairnResource::Action { .. }
        | CairnResource::ProjectActions { .. }
        | CairnResource::ProjectAction { .. } => {
            off_frame(|| library::render(orch, request, resource, db, params)).await?
        }
        CairnResource::ProjectPages { .. }
        | CairnResource::NodePages { .. }
        | CairnResource::NodePage { .. }
        | CairnResource::NodePageLog { .. }
        | CairnResource::Workflows
        | CairnResource::Workflow { .. }
        | CairnResource::ProjectWorkflows { .. }
        | CairnResource::ProjectWorkflow { .. }
        | CairnResource::ProjectServices { .. }
        | CairnResource::ProjectService { .. }
        | CairnResource::ProjectServiceStatus { .. }
        | CairnResource::ProjectServiceLog { .. }
        | CairnResource::ProjectPublish { .. }
        | CairnResource::ProjectPublication { .. }
        | CairnResource::ProjectPublicationLegLog { .. }
        | CairnResource::ThreadBuckets { .. }
        | CairnResource::ThreadTools { .. }
        | CairnResource::ThreadTool { .. }
        | CairnResource::NodeTools { .. }
        | CairnResource::NodeTool { .. }
        | CairnResource::ThreadServices { .. }
        | CairnResource::ThreadService { .. }
        | CairnResource::ThreadServiceStatus { .. }
        | CairnResource::ThreadServiceLog { .. } => {
            off_frame(|| services::render(orch, request, resource, db, params)).await?
        }
        CairnResource::ProjectEvents { .. }
        | CairnResource::ProjectEvent { .. }
        | CairnResource::ProjectEventEndpoints { .. }
        | CairnResource::ProjectEventEndpoint { .. }
        | CairnResource::ProjectEventDelivery { .. }
        | CairnResource::WorkspaceEvents
        | CairnResource::WorkspaceEvent { .. }
        | CairnResource::SettingsSection { .. }
        | CairnResource::Settings
        | CairnResource::Projects
        | CairnResource::ProjectSettings { .. }
        | CairnResource::ProjectSettingsSection { .. }
        | CairnResource::ProjectPreferences { .. }
        | CairnResource::ProjectReferences { .. }
        | CairnResource::ProjectReference { .. } => {
            off_frame(|| workspace::render(orch, request, resource, db, params)).await?
        }
        CairnResource::NodeTerminal { .. }
        | CairnResource::TaskTerminal { .. }
        | CairnResource::ProjectTerminal { .. }
        | CairnResource::NodeRepl { .. }
        | CairnResource::NodeBrowser { .. }
        | CairnResource::TaskBrowser { .. }
        | CairnResource::ProjectBrowser { .. }
        | CairnResource::ProjectBrowserNetworkRequest { .. }
        | CairnResource::NodeBrowserNetworkRequest { .. }
        | CairnResource::TaskBrowserNetworkRequest { .. }
        | CairnResource::Bug
        | CairnResource::DevLaunchTicket
        | CairnResource::Rebuilds
        | CairnResource::Rebuild { .. }
        | CairnResource::Help
        | CairnResource::SearchWeb
        | CairnResource::ProjectSearch { .. }
        | CairnResource::WorkspaceSearch
        | CairnResource::JobSearch { .. }
        | CairnResource::StoredSearch { .. }
        | CairnResource::Searches
        | CairnResource::NodeSearches { .. }
        | CairnResource::Mcp { .. } => {
            off_frame(|| live::render(orch, request, resource, db, params)).await?
        }
        CairnResource::ProjectImage { .. } => {
            unreachable!("project images are intercepted before text rendering")
        }
        CairnResource::ProjectAttachment { .. } => {
            unreachable!("attachments are materialized before text rendering")
        }
        CairnResource::NodeScratch { .. }
        | CairnResource::ThreadScratch { .. }
        | CairnResource::ThreadBucket { .. } => {
            unreachable!("scratch and bucket objects are materialized before text rendering")
        }
        CairnResource::NodePermission { .. } | CairnResource::TaskPermission { .. } => {
            unreachable!("permission details are materialized with their affordance")
        }
        CairnResource::Reporters | CairnResource::Reporter { .. } => {
            unreachable!("reporter bodies are materialized before grep and window projections")
        }
        CairnResource::ExecutionOutput { .. } => {
            unreachable!("execution output is materialized with its own body and metadata")
        }
    };
    Ok(body)
}

pub(super) fn resource_json_format(
    params: &[QueryParam],
    resource: &str,
    keys: &[&str],
) -> Result<bool, String> {
    if let Some(param) = params
        .iter()
        .find(|param| param.key != "format" && !keys.contains(&param.key.as_str()))
    {
        return Err(format!(
            "Unsupported query parameter for {resource}: {}",
            param.key
        ));
    }
    match find_query_value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!(
            "Unsupported format `{other}` for {resource}: expected format=json, or omit format for Markdown"
        )),
    }
}

pub(super) fn render_help(params: &[QueryParam]) -> String {
    match find_query_value(params, "kind") {
        Some(slug) => match cairn_uri::ResourceKind::from_slug(slug) {
            Some(kind) => help_page_for_kind(kind),
            None => format!(
                "Unknown resource-kind slug '{slug}' for cairn://help?kind=. Expected a kebab-case resource-kind slug such as `issue`, `node`, or `node-artifact`."
            ),
        },
        None => reject_query_params("help", params).unwrap_or_else(cairn_core::system_prompt::cairn_help),
    }
}
