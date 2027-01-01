use super::types::{CairnResource, OutputOwner, QuestionAddress};

impl CairnResource {
    pub fn project_key(&self) -> Option<&str> {
        use CairnResource::*;
        match self {
            Self::ExecutionOutput { owner } => match owner {
                OutputOwner::ProjectTerminal { project, .. }
                | OutputOwner::NodeTerminal { project, .. }
                | OutputOwner::TaskTerminal { project, .. }
                | OutputOwner::NodeBatchItem { project, .. }
                | OutputOwner::TaskBatchItem { project, .. }
                | OutputOwner::NodeCallItem { project, .. }
                | OutputOwner::TaskCallItem { project, .. } => Some(project),
            },
            Project { project, .. }
            | ProjectImage { project, .. }
            | ProjectImages { project, .. }
            | ProjectAttachment { project, .. }
            | ProjectAttachments { project, .. }
            | ProjectIssues { project, .. }
            | ProjectPosts { project, .. }
            | ProjectTenets { project, .. }
            | ProjectTenet { project, .. }
            | ProjectAll { project, .. }
            | ProjectPages { project, .. }
            | ProjectCodemap { project, .. }
            | ProjectImpact { project, .. }
            | ProjectQueue { project, .. }
            | ProjectMap { project, .. }
            | ProjectHome { project, .. }
            | ProjectHeadlines { project, .. }
            | ProjectNotices { project, .. }
            | ProjectCheckResults { project, .. }
            | ProjectVcsDiff { project }
            | ProjectVcsAncestry { project }
            | ProjectVcsLog { project }
            | ProjectVcsBlame { project }
            | Issue { project, .. }
            | ProjectThreads { project, .. }
            | Thread { project, .. }
            | ThreadScratch { project, .. }
            | ThreadTools { project, .. }
            | ThreadTool { project, .. }
            | Node { project, .. }
            | NodeChat { project, .. }
            | NodeChatRaw { project, .. }
            | NodeChatTurn { project, .. }
            | NodeChatEvent { project, .. }
            | NodeScratch { project, .. }
            | NodeTools { project, .. }
            | NodeTool { project, .. }
            | NodeArtifact { project, .. }
            | NodeSymbols { project, .. }
            | ProjectSymbols { project, .. }
            | ProjectSearch { project }
            | NodeTerminal { project, .. }
            | NodeRepl { project, .. }
            | TaskTerminal { project, .. }
            | NodeBrowser { project, .. }
            | TaskBrowser { project, .. }
            | Task { project, .. }
            | TaskChat { project, .. }
            | TaskChatRaw { project, .. }
            | TaskChatTurn { project, .. }
            | TaskChatEvent { project, .. }
            | TaskArtifact { project, .. }
            | JobTodos { project, .. }
            | JobSearch { project, .. }
            | NodeSearches { project, .. }
            | HomeFeed { project, .. }
            | NodeRelevant { project, .. }
            | NodeTasks { project, .. }
            | NodeAgentCalls { project, .. }
            | NodeWakes { project, .. }
            | NodeChecks { project, .. }
            | NodeCheckRequests { project, .. }
            | NodeBatches { project, .. }
            | NodeBatch { project, .. }
            | TaskBatches { project, .. }
            | TaskBatch { project, .. }
            | NodeCalls { project, .. }
            | NodeCall { project, .. }
            | TaskCalls { project, .. }
            | TaskCall { project, .. }
            | NodeWrite { project, .. }
            | TaskWrite { project, .. }
            | TaskChecks { project, .. }
            | TaskCheckRequests { project, .. }
            | NodeQuestions { project, .. }
            | NodeQuestion { project, .. }
            | NodePermissions { project, .. }
            | NodePermission { project, .. }
            | TaskPermissions { project, .. }
            | TaskPermission { project, .. }
            | TaskQuestions { project, .. }
            | TaskQuestion { project, .. }
            | NodeMessages { project, .. }
            | NodeProgress { project, .. }
            | TaskMessages { project, .. }
            | ProjectMessages { project, .. }
            | ProjectMessage { project, .. }
            | IssueMessages { project, .. }
            | Changed { project, .. }
            | IssueExecutions { project, .. }
            | IssueComments { project, .. }
            | IssueComment { project, .. }
            | IssueExecution { project, .. }
            | NodeDiff { project, .. }
            | NodeRebase { project, .. }
            | NodeUpstreamSync { project, .. }
            | NodeImpact { project, .. }
            | NodePreview { project, .. }
            | IssuePreview { project, .. }
            | ProjectPreviews { project }
            | ProjectPullRequests { project }
            | ProjectMetrics { project }
            | ProjectMetric { project, .. }
            | ProjectRoadmaps { project }
            | ProjectRoadmap { project, .. }
            | ProjectChannels { project }
            | ProjectLinearChannel { project }
            | ProjectLinearSession { project, .. }
            | NodeMetrics { project, .. }
            | ProjectTerminal { project, .. }
            | ProjectBrowser { project, .. }
            | ProjectSkills { project, .. }
            | ProjectSkill { project, .. }
            | NodeEras { project, .. }
            | NodeEra { project, .. }
            | NodePages { project, .. }
            | NodePage { project, .. }
            | NodePageLog { project, .. }
            | ProjectServices { project, .. }
            | ProjectService { project, .. }
            | ProjectServiceStatus { project, .. }
            | ProjectServiceLog { project, .. }
            | ProjectPublish { project, .. }
            | ProjectPublication { project, .. }
            | ProjectPublicationLegLog { project, .. }
            | ProjectRoutes { project, .. }
            | ProjectRoute { project, .. }
            | ProjectRouteHistory { project, .. }
            | ProjectRouteHistoryEntry { project, .. }
            | ProjectEventFeedback { project, .. }
            | ProjectEvents { project, .. }
            | ProjectEvent { project, .. }
            | ProjectEventEndpoints { project, .. }
            | ProjectEventEndpoint { project, .. }
            | ProjectEventDelivery { project, .. }
            | ProjectResponses { project, .. }
            | ProjectResponse { project, .. }
            | ProjectResponseHistory { project, .. }
            | ProjectResponseHistoryEntry { project, .. }
            | ProjectAgents { project, .. }
            | ProjectAgent { project, .. }
            | ProjectAddons { project, .. }
            | ProjectAddon { project, .. }
            | ProjectActions { project, .. }
            | ProjectAction { project, .. }
            | ProjectSettings { project, .. }
            | ProjectSettingsSection { project, .. }
            | ProjectPreferences { project, .. }
            | ProjectBrowserNetworkRequest { project, .. }
            | NodeBrowserNetworkRequest { project, .. }
            | TaskBrowserNetworkRequest { project, .. } => Some(project.as_str()),
            _ => None,
        }
    }

    pub fn project(&self) -> Option<&str> {
        match self {
            Self::ExecutionOutput { owner } => match owner {
                OutputOwner::ProjectTerminal { project, .. }
                | OutputOwner::NodeTerminal { project, .. }
                | OutputOwner::TaskTerminal { project, .. }
                | OutputOwner::NodeBatchItem { project, .. }
                | OutputOwner::TaskBatchItem { project, .. }
                | OutputOwner::NodeCallItem { project, .. }
                | OutputOwner::TaskCallItem { project, .. } => Some(project),
            },
            Self::ProjectSettings { project }
            | Self::ProjectSettingsSection { project, .. }
            | Self::ProjectPreferences { project } => Some(project),
            Self::Settings | Self::SettingsSection { .. } | Self::Projects => None,
            Self::Project { project }
            | Self::ProjectImage { project, .. }
            | Self::ProjectImages { project, .. }
            | Self::ProjectAttachment { project, .. }
            | Self::ProjectAttachments { project, .. }
            | Self::ProjectIssues { project }
            | Self::ProjectPosts { project }
            | Self::ProjectTenets { project }
            | Self::ProjectTenet { project, .. }
            | Self::ProjectAll { project }
            | Self::ProjectPages { project }
            | Self::ProjectCodemap { project }
            | Self::ProjectImpact { project }
            | Self::ProjectQueue { project }
            | Self::ProjectMap { project }
            | Self::ProjectHome { project }
            | Self::ProjectHeadlines { project }
            | Self::ProjectNotices { project }
            | Self::ProjectCheckResults { project, .. }
            | Self::ProjectCheckObservation { project, .. }
            | Self::ProjectCheckRequest { project, .. }
            | Self::ProjectRequest { project, .. }
            | Self::ProjectVcsDiff { project }
            | Self::ProjectVcsAncestry { project }
            | Self::ProjectVcsLog { project }
            | Self::ProjectVcsBlame { project }
            | Self::Issue { project, .. }
            | Self::ProjectThreads { project, .. }
            | Self::Thread { project, .. }
            | Self::ThreadChildren { project, .. }
            | Self::ThreadQueue { project, .. }
            | Self::ThreadDb { project, .. }
            | Self::ThreadDbSchema { project, .. }
            | Self::ThreadDbTable { project, .. }
            | Self::ThreadDbRow { project, .. }
            | Self::ThreadServices { project, .. }
            | Self::ThreadMetrics { project, .. }
            | Self::ThreadService { project, .. }
            | Self::ThreadServiceStatus { project, .. }
            | Self::ThreadServiceLog { project, .. }
            | Self::ThreadScratch { project, .. }
            | Self::ThreadTools { project, .. }
            | Self::ThreadTool { project, .. }
            | Self::ThreadQuestions { project, .. }
            | Self::ThreadQuestion { project, .. }
            | Self::ThreadBuckets { project, .. }
            | Self::ThreadBucket { project, .. }
            | Self::Node { project, .. }
            | Self::NodeChat { project, .. }
            | Self::NodeChatRaw { project, .. }
            | Self::NodeChatTurn { project, .. }
            | Self::NodeChatEvent { project, .. }
            | Self::NodeArtifact { project, .. }
            | Self::NodeTerminal { project, .. }
            | Self::NodeRepl { project, .. }
            | Self::TaskTerminal { project, .. }
            | Self::NodeBrowser { project, .. }
            | Self::NodeBrowserNetworkRequest { project, .. }
            | Self::TaskBrowser { project, .. }
            | Self::TaskBrowserNetworkRequest { project, .. }
            | Self::Task { project, .. }
            | Self::TaskChat { project, .. }
            | Self::TaskChatRaw { project, .. }
            | Self::TaskChatTurn { project, .. }
            | Self::TaskChatEvent { project, .. }
            | Self::TaskArtifact { project, .. }
            | Self::JobTodos { project, .. }
            | Self::JobSearch { project, .. }
            | Self::NodeSearches { project, .. }
            | Self::HomeFeed { project, .. }
            | Self::NodeRelevant { project, .. }
            | Self::NodeTasks { project, .. }
            | Self::NodeAgentCalls { project, .. }
            | Self::NodeWakes { project, .. }
            | Self::NodeChecks { project, .. }
            | Self::NodeCheckRequests { project, .. }
            | Self::NodeBatches { project, .. }
            | Self::NodeBatch { project, .. }
            | Self::TaskBatches { project, .. }
            | Self::TaskBatch { project, .. }
            | Self::NodeCalls { project, .. }
            | Self::NodeCall { project, .. }
            | Self::TaskCalls { project, .. }
            | Self::TaskCall { project, .. }
            | Self::NodeWrite { project, .. }
            | Self::TaskWrite { project, .. }
            | Self::TaskChecks { project, .. }
            | Self::TaskCheckRequests { project, .. }
            | Self::NodeScratch { project, .. }
            | Self::NodeTools { project, .. }
            | Self::NodeTool { project, .. }
            | Self::NodeQuestions { project, .. }
            | Self::NodeQuestion { project, .. }
            | Self::NodePermissions { project, .. }
            | Self::NodePermission { project, .. }
            | Self::TaskPermissions { project, .. }
            | Self::TaskPermission { project, .. }
            | Self::TaskQuestions { project, .. }
            | Self::TaskQuestion { project, .. }
            | Self::NodeMessages { project, .. }
            | Self::NodeProgress { project, .. }
            | Self::TaskMessages { project, .. }
            | Self::ProjectMessages { project }
            | Self::ProjectMessage { project, .. }
            | Self::IssueMessages { project, .. }
            | Self::IssueComments { project, .. }
            | Self::IssueComment { project, .. }
            | Self::Changed { project, .. }
            | Self::IssueExecutions { project, .. }
            | Self::IssueExecution { project, .. }
            | Self::NodeDiff { project, .. }
            | Self::NodeRebase { project, .. }
            | Self::NodeUpstreamSync { project, .. }
            | Self::NodeImpact { project, .. }
            | Self::NodePreview { project, .. }
            | Self::IssuePreview { project, .. }
            | Self::ProjectPreviews { project }
            | Self::ProjectPullRequests { project }
            | Self::ProjectMetrics { project }
            | Self::ProjectMetric { project, .. }
            | Self::ProjectRoadmaps { project }
            | Self::ProjectRoadmap { project, .. }
            | Self::ProjectChannels { project }
            | Self::ProjectLinearChannel { project }
            | Self::ProjectLinearSession { project, .. }
            | Self::NodeMetrics { project, .. }
            | Self::ProjectTerminal { project, .. }
            | Self::ProjectBrowser { project, .. }
            | Self::ProjectBrowserNetworkRequest { project, .. }
            | Self::ProjectSkills { project }
            | Self::ProjectSkill { project, .. }
            | Self::ProjectReferences { project }
            | Self::ProjectReference { project, .. }
            | Self::NodeEras { project, .. }
            | Self::NodeEra { project, .. }
            | Self::NodePages { project, .. }
            | Self::NodePage { project, .. }
            | Self::NodePageLog { project, .. }
            | Self::ProjectWorkflows { project }
            | Self::ProjectWorkflow { project, .. }
            | Self::ProjectServices { project }
            | Self::ProjectService { project, .. }
            | Self::ProjectServiceStatus { project, .. }
            | Self::ProjectServiceLog { project, .. }
            | Self::ProjectPublish { project }
            | Self::ProjectPublication { project, .. }
            | Self::ProjectPublicationLegLog { project, .. }
            | Self::ProjectRoutes { project }
            | Self::ProjectRoute { project, .. }
            | Self::ProjectRouteHistory { project, .. }
            | Self::ProjectRouteHistoryEntry { project, .. }
            | Self::ProjectEventFeedback { project }
            | Self::ProjectEvents { project }
            | Self::ProjectEvent { project, .. }
            | Self::ProjectEventEndpoints { project }
            | Self::ProjectEventEndpoint { project, .. }
            | Self::ProjectEventDelivery { project, .. }
            | Self::ProjectResponses { project }
            | Self::ProjectResponse { project, .. }
            | Self::ProjectResponseHistory { project, .. }
            | Self::ProjectResponseHistoryEntry { project, .. }
            | Self::ProjectAgents { project }
            | Self::ProjectAgent { project, .. }
            | Self::ProjectAddons { project }
            | Self::ProjectAddon { project, .. }
            | Self::ProjectActions { project }
            | Self::ProjectAction { project, .. }
            | Self::NodeSymbols { project, .. }
            | Self::ProjectSymbols { project, .. }
            | Self::ProjectSearch { project } => Some(project),
            Self::Posts
            | Self::Post { .. }
            | Self::PostComment { .. }
            | Self::Routes
            | Self::Route { .. }
            | Self::RouteHistory { .. }
            | Self::RouteHistoryEntry { .. }
            | Self::WorkspaceEvents
            | Self::WorkspaceEvent { .. }
            | Self::Packs
            | Self::Pack { .. }
            | Self::PackItem { .. }
            | Self::Skills
            | Self::Skill { .. }
            | Self::Labels
            | Self::Label { .. }
            | Self::Workflows
            | Self::Workflow { .. }
            | Self::Responses
            | Self::Response { .. }
            | Self::ResponseHistory { .. }
            | Self::ResponseHistoryEntry { .. }
            | Self::Agents
            | Self::Agent { .. }
            | Self::Addons
            | Self::Addon { .. }
            | Self::Actions
            | Self::Action { .. }
            | Self::Db
            | Self::DbTable { .. }
            | Self::DbRow { .. }
            | Self::Dev
            | Self::DevDb
            | Self::DevPid
            | Self::DevLaunchTicket
            | Self::Logs
            | Self::Channels
            | Self::ChannelsProvider { .. }
            | Self::ChannelsConversation { .. }
            | Self::Operator
            | Self::OperatorTransport { .. }
            | Self::Executors
            | Self::Executor { .. }
            | Self::ExecutorLease { .. }
            | Self::Requests
            | Self::Request { .. }
            | Self::Grants
            | Self::Grant { .. }
            | Self::Models
            | Self::ModelsCatalog
            | Self::ModelsDecide
            | Self::ModelsEmbed
            | Self::ModelsComplete
            | Self::ModelsImage
            | Self::ModelsSpeak
            | Self::ModelsAccounts
            | Self::ModelsAccount { .. }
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
            | Self::Inference
            | Self::InferenceProfiles
            | Self::InferenceDeployments
            | Self::InferenceDeployment { .. }
            | Self::InferencePools
            | Self::InferenceRequests
            | Self::InferenceModels
            | Self::InferenceModel { .. }
            | Self::InferenceProfile { .. }
            | Self::InferenceVerifications
            | Self::InferenceVerification { .. }
            | Self::InferenceModelFiles { .. }
            | Self::InferencePoolHardware { .. }
            | Self::InferenceFit
            | Self::InferenceTemplates
            | Self::InferenceTemplate { .. }
            | Self::InferenceGenerations
            | Self::InferenceGeneration { .. }
            | Self::InferenceRuns
            | Self::InferenceRun { .. }
            | Self::Bug
            | Self::Rebuilds
            | Self::Rebuild { .. }
            | Self::Reporters
            | Self::Reporter { .. }
            | Self::Help
            | Self::SearchWeb
            | Self::WorkspaceSearch
            | Self::StoredSearch { .. }
            | Self::Searches
            | Self::Mcp { .. } => None,
        }
    }

    pub fn issue_number(&self) -> Option<i32> {
        match self {
            Self::ExecutionOutput { owner } => match owner {
                OutputOwner::ProjectTerminal { .. } => None,
                OutputOwner::NodeTerminal { number, .. }
                | OutputOwner::TaskTerminal { number, .. }
                | OutputOwner::NodeBatchItem { number, .. }
                | OutputOwner::TaskBatchItem { number, .. }
                | OutputOwner::NodeCallItem { number, .. }
                | OutputOwner::TaskCallItem { number, .. } => Some(*number),
            },
            Self::Settings
            | Self::SettingsSection { .. }
            | Self::Projects
            | Self::ProjectSettings { .. }
            | Self::ProjectSettingsSection { .. }
            | Self::ProjectPreferences { .. } => None,
            Self::Issue { number, .. }
            | Self::Node { number, .. }
            | Self::NodeChat { number, .. }
            | Self::NodeChatRaw { number, .. }
            | Self::NodeChatTurn { number, .. }
            | Self::NodeChatEvent { number, .. }
            | Self::NodeArtifact { number, .. }
            | Self::NodeTerminal { number, .. }
            | Self::NodeRepl { number, .. }
            | Self::TaskTerminal { number, .. }
            | Self::NodeBrowser { number, .. }
            | Self::NodeBrowserNetworkRequest { number, .. }
            | Self::TaskBrowser { number, .. }
            | Self::TaskBrowserNetworkRequest { number, .. }
            | Self::Task { number, .. }
            | Self::TaskChat { number, .. }
            | Self::TaskChatRaw { number, .. }
            | Self::TaskChatTurn { number, .. }
            | Self::TaskChatEvent { number, .. }
            | Self::TaskArtifact { number, .. }
            | Self::JobTodos { number, .. }
            | Self::JobSearch { number, .. }
            | Self::NodeSearches { number, .. }
            | Self::HomeFeed { number, .. }
            | Self::NodeRelevant { number, .. }
            | Self::NodeTasks { number, .. }
            | Self::NodeAgentCalls { number, .. }
            | Self::NodeWakes { number, .. }
            | Self::NodeChecks { number, .. }
            | Self::NodeCheckRequests { number, .. }
            | Self::NodeBatches { number, .. }
            | Self::NodeBatch { number, .. }
            | Self::TaskBatches { number, .. }
            | Self::TaskBatch { number, .. }
            | Self::NodeCalls { number, .. }
            | Self::NodeCall { number, .. }
            | Self::TaskCalls { number, .. }
            | Self::TaskCall { number, .. }
            | Self::NodeWrite { number, .. }
            | Self::TaskWrite { number, .. }
            | Self::TaskChecks { number, .. }
            | Self::TaskCheckRequests { number, .. }
            | Self::NodeScratch { number, .. }
            | Self::NodeTools { number, .. }
            | Self::NodeTool { number, .. }
            | Self::NodeQuestions { number, .. }
            | Self::NodeQuestion { number, .. }
            | Self::NodePermissions { number, .. }
            | Self::NodePermission { number, .. }
            | Self::TaskPermissions { number, .. }
            | Self::TaskPermission { number, .. }
            | Self::TaskQuestions { number, .. }
            | Self::TaskQuestion { number, .. }
            | Self::NodeMessages { number, .. }
            | Self::NodeProgress { number, .. }
            | Self::TaskMessages { number, .. }
            | Self::IssueMessages { number, .. }
            | Self::IssueComments { number, .. }
            | Self::IssueComment { number, .. }
            | Self::Changed { number, .. }
            | Self::IssueExecutions { number, .. }
            | Self::IssueExecution { number, .. }
            | Self::NodeDiff { number, .. }
            | Self::NodeRebase { number, .. }
            | Self::NodeUpstreamSync { number, .. }
            | Self::NodeImpact { number, .. }
            | Self::NodePreview { number, .. }
            | Self::NodeMetrics { number, .. }
            | Self::IssuePreview { number, .. }
            | Self::NodeEras { number, .. }
            | Self::NodeEra { number, .. }
            | Self::NodePages { number, .. }
            | Self::NodePage { number, .. }
            | Self::NodePageLog { number, .. }
            | Self::NodeSymbols { number, .. } => Some(*number),
            Self::ProjectThreads { .. }
            | Self::Thread { .. }
            | Self::ThreadChildren { .. }
            | Self::ThreadQueue { .. }
            | Self::ThreadDb { .. }
            | Self::ThreadDbSchema { .. }
            | Self::ThreadDbTable { .. }
            | Self::ThreadDbRow { .. }
            | Self::ThreadServices { .. }
            | Self::ThreadMetrics { .. }
            | Self::ThreadService { .. }
            | Self::ThreadServiceStatus { .. }
            | Self::ThreadServiceLog { .. }
            | Self::ThreadScratch { .. }
            | Self::ThreadTools { .. }
            | Self::ThreadTool { .. }
            | Self::ThreadQuestions { .. }
            | Self::ThreadQuestion { .. }
            | Self::ThreadBuckets { .. }
            | Self::ThreadBucket { .. }
            | Self::Project { .. }
            | Self::ProjectIssues { .. }
            | Self::Posts
            | Self::Post { .. }
            | Self::PostComment { .. }
            | Self::ProjectPosts { .. }
            | Self::ProjectTenets { .. }
            | Self::ProjectTenet { .. }
            | Self::ProjectAll { .. }
            | Self::ProjectPages { .. }
            | Self::ProjectCodemap { .. }
            | Self::ProjectImpact { .. }
            | Self::ProjectQueue { .. }
            | Self::ProjectMap { .. }
            | Self::ProjectHome { .. }
            | Self::ProjectHeadlines { .. }
            | Self::ProjectNotices { .. }
            | Self::ProjectCheckResults { .. }
            | Self::ProjectVcsDiff { .. }
            | Self::ProjectVcsAncestry { .. }
            | Self::ProjectVcsLog { .. }
            | Self::ProjectVcsBlame { .. }
            | Self::ProjectMessages { .. }
            | Self::ProjectMessage { .. }
            | Self::ProjectTerminal { .. }
            | Self::ProjectBrowser { .. }
            | Self::ProjectBrowserNetworkRequest { .. }
            | Self::ProjectPreviews { .. }
            | Self::ProjectPullRequests { .. }
            | Self::ProjectMetrics { .. }
            | Self::ProjectMetric { .. }
            | Self::ProjectRoadmaps { .. }
            | Self::ProjectRoadmap { .. }
            | Self::ProjectChannels { .. }
            | Self::ProjectLinearChannel { .. }
            | Self::ProjectLinearSession { .. }
            | Self::Packs
            | Self::Pack { .. }
            | Self::PackItem { .. }
            | Self::Skills
            | Self::Skill { .. }
            | Self::ProjectSkills { .. }
            | Self::ProjectSkill { .. }
            | Self::ProjectReferences { .. }
            | Self::ProjectReference { .. }
            | Self::Labels
            | Self::Label { .. }
            | Self::Routes
            | Self::Route { .. }
            | Self::RouteHistory { .. }
            | Self::RouteHistoryEntry { .. }
            | Self::ProjectRoutes { .. }
            | Self::ProjectRoute { .. }
            | Self::ProjectRouteHistory { .. }
            | Self::ProjectRouteHistoryEntry { .. }
            | Self::ProjectEventFeedback { .. }
            | Self::ProjectEvents { .. }
            | Self::ProjectEvent { .. }
            | Self::ProjectEventEndpoints { .. }
            | Self::ProjectEventEndpoint { .. }
            | Self::ProjectEventDelivery { .. }
            | Self::WorkspaceEvents
            | Self::WorkspaceEvent { .. }
            | Self::Responses
            | Self::Response { .. }
            | Self::ResponseHistory { .. }
            | Self::ResponseHistoryEntry { .. }
            | Self::ProjectResponses { .. }
            | Self::ProjectResponse { .. }
            | Self::ProjectResponseHistory { .. }
            | Self::ProjectResponseHistoryEntry { .. }
            | Self::Agents
            | Self::Agent { .. }
            | Self::ProjectAgents { .. }
            | Self::ProjectAgent { .. }
            | Self::Addons
            | Self::Addon { .. }
            | Self::ProjectAddons { .. }
            | Self::ProjectAddon { .. }
            | Self::Actions
            | Self::Action { .. }
            | Self::ProjectActions { .. }
            | Self::ProjectAction { .. }
            | Self::Workflows
            | Self::Workflow { .. }
            | Self::ProjectWorkflows { .. }
            | Self::ProjectWorkflow { .. }
            | Self::ProjectServices { .. }
            | Self::ProjectService { .. }
            | Self::ProjectServiceStatus { .. }
            | Self::ProjectServiceLog { .. }
            | Self::ProjectPublish { .. }
            | Self::ProjectPublication { .. }
            | Self::ProjectPublicationLegLog { .. }
            | Self::ProjectSymbols { .. }
            | Self::ProjectSearch { .. }
            | Self::Db
            | Self::DbTable { .. }
            | Self::DbRow { .. }
            | Self::Dev
            | Self::DevDb
            | Self::DevPid
            | Self::DevLaunchTicket
            | Self::Logs
            | Self::Channels
            | Self::ChannelsProvider { .. }
            | Self::ChannelsConversation { .. }
            | Self::Operator
            | Self::OperatorTransport { .. }
            | Self::Executors
            | Self::Executor { .. }
            | Self::ExecutorLease { .. }
            | Self::Requests
            | Self::Request { .. }
            | Self::Grants
            | Self::Grant { .. }
            | Self::Models
            | Self::ModelsCatalog
            | Self::ModelsDecide
            | Self::ModelsEmbed
            | Self::ModelsComplete
            | Self::ModelsImage
            | Self::ModelsSpeak
            | Self::ModelsAccounts
            | Self::ModelsAccount { .. }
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
            | Self::Inference
            | Self::InferenceProfiles
            | Self::InferenceDeployments
            | Self::InferenceDeployment { .. }
            | Self::InferencePools
            | Self::InferenceRequests
            | Self::InferenceModels
            | Self::InferenceModel { .. }
            | Self::InferenceProfile { .. }
            | Self::InferenceVerifications
            | Self::InferenceVerification { .. }
            | Self::InferenceModelFiles { .. }
            | Self::InferencePoolHardware { .. }
            | Self::InferenceFit
            | Self::InferenceTemplates
            | Self::InferenceTemplate { .. }
            | Self::InferenceGenerations
            | Self::InferenceGeneration { .. }
            | Self::InferenceRuns
            | Self::InferenceRun { .. }
            | Self::Bug
            | Self::Rebuilds
            | Self::Rebuild { .. }
            | Self::Reporters
            | Self::Reporter { .. }
            | Self::Help
            | Self::SearchWeb
            | Self::WorkspaceSearch
            | Self::StoredSearch { .. }
            | Self::Searches
            | Self::Mcp { .. } => None,
            Self::ProjectImage { .. }
            | Self::ProjectImages { .. }
            | Self::ProjectAttachment { .. }
            | Self::ProjectAttachments { .. }
            | Self::ProjectCheckObservation { .. }
            | Self::ProjectCheckRequest { .. }
            | Self::ProjectRequest { .. } => None,
        }
    }

    pub fn node_id(&self) -> Option<&str> {
        match self {
            Self::ExecutionOutput { owner } => match owner {
                OutputOwner::ProjectTerminal { .. } => None,
                OutputOwner::NodeTerminal { node_id, .. }
                | OutputOwner::TaskTerminal { node_id, .. }
                | OutputOwner::NodeBatchItem { node_id, .. }
                | OutputOwner::TaskBatchItem { node_id, .. }
                | OutputOwner::NodeCallItem { node_id, .. }
                | OutputOwner::TaskCallItem { node_id, .. } => Some(node_id),
            },
            Self::Node { node_id, .. }
            | Self::NodeChat { node_id, .. }
            | Self::NodeChatRaw { node_id, .. }
            | Self::NodeChatTurn { node_id, .. }
            | Self::NodeChatEvent { node_id, .. }
            | Self::NodeArtifact { node_id, .. }
            | Self::NodeTerminal { node_id, .. }
            | Self::NodeRepl { node_id, .. }
            | Self::TaskTerminal { node_id, .. }
            | Self::NodeBrowser { node_id, .. }
            | Self::NodeBrowserNetworkRequest { node_id, .. }
            | Self::TaskBrowser { node_id, .. }
            | Self::TaskBrowserNetworkRequest { node_id, .. }
            | Self::Task { node_id, .. }
            | Self::TaskChat { node_id, .. }
            | Self::TaskChatRaw { node_id, .. }
            | Self::TaskChatTurn { node_id, .. }
            | Self::TaskChatEvent { node_id, .. }
            | Self::TaskArtifact { node_id, .. }
            | Self::JobTodos { node_id, .. }
            | Self::JobSearch { node_id, .. }
            | Self::NodeSearches { node_id, .. }
            | Self::HomeFeed { node_id, .. }
            | Self::NodeRelevant { node_id, .. }
            | Self::NodeTasks { node_id, .. }
            | Self::NodeAgentCalls { node_id, .. }
            | Self::NodeScratch { node_id, .. }
            | Self::NodeTools { node_id, .. }
            | Self::NodeTool { node_id, .. }
            | Self::NodeQuestions { node_id, .. }
            | Self::NodeQuestion { node_id, .. }
            | Self::NodePermissions { node_id, .. }
            | Self::NodePermission { node_id, .. }
            | Self::TaskPermissions { node_id, .. }
            | Self::TaskPermission { node_id, .. }
            | Self::TaskQuestions { node_id, .. }
            | Self::TaskQuestion { node_id, .. }
            | Self::NodeMessages { node_id, .. }
            | Self::NodeProgress { node_id, .. }
            | Self::TaskMessages { node_id, .. }
            | Self::NodeDiff { node_id, .. }
            | Self::NodeRebase { node_id, .. }
            | Self::NodeUpstreamSync { node_id, .. }
            | Self::NodeImpact { node_id, .. }
            | Self::NodePreview { node_id, .. }
            | Self::NodeMetrics { node_id, .. }
            | Self::NodeEras { node_id, .. }
            | Self::NodeEra { node_id, .. }
            | Self::NodePages { node_id, .. }
            | Self::NodePage { node_id, .. }
            | Self::NodePageLog { node_id, .. }
            | Self::NodeSymbols { node_id, .. } => Some(node_id),
            _ => None,
        }
    }

    pub fn write_id(&self) -> Option<&str> {
        match self {
            Self::NodeWrite { write_id, .. } | Self::TaskWrite { write_id, .. } => Some(write_id),
            _ => None,
        }
    }

    pub fn as_question(&self) -> Option<QuestionAddress<'_>> {
        match self {
            Self::NodeQuestion {
                project,
                number,
                exec_seq,
                node_id,
                segment,
            } => Some(QuestionAddress {
                project,
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.as_str().into(),
                task_name: None,
                segment,
            }),
            Self::ThreadQuestion {
                project,
                home,
                segment,
            } => Some(QuestionAddress {
                project,
                number: 0,
                exec_seq: 0,
                node_id: home.session_coordinate().into(),
                task_name: None,
                segment,
            }),
            Self::TaskQuestion {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                segment,
            } => Some(QuestionAddress {
                project,
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.as_str().into(),
                task_name: Some(task_name),
                segment,
            }),
            _ => None,
        }
    }
}
