use std::collections::BTreeMap;

use cairn_core::internal::callback::read_policy::target_refusal;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::home::{
    is_home_relative_target, resolve_home_relative_against, resolve_home_relative_resource_uri,
};
use cairn_db::storage::address_lookup::{lookup, KeyStep, Lookup, PROJECT_BY_KEY};
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::Value;
use cairn_uri::{CairnResource, ResourceKind as K, ThreadHome};

use super::thread_row_status::ThreadRowKey;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum StatusProvider {
    Issue,
    Artifact,
    Request,
    CheckRequest,
    Tenet,
    Metric,
    ThreadRow,
}

#[derive(Clone, Copy)]
pub(super) enum UnavailableReason {
    Live,
    NotImplemented,
    RecordNotMoved,
}

impl UnavailableReason {
    fn message(self) -> &'static str {
        match self {
            Self::Live => "no stored status",
            Self::NotImplemented => "not implemented for this address kind",
            Self::RecordNotMoved => "this thread's record has not been moved into the database yet",
        }
    }
}

enum StatusSource {
    Provider(StatusProvider),
    NoStatus,
    Unavailable(UnavailableReason),
}

fn status_source(kind: K) -> StatusSource {
    match kind {
        K::Issue => StatusSource::Provider(StatusProvider::Issue),
        K::NodeArtifact | K::TaskArtifact => StatusSource::Provider(StatusProvider::Artifact),
        K::Request => StatusSource::Provider(StatusProvider::Request),
        K::ProjectCheckRequest => StatusSource::Provider(StatusProvider::CheckRequest),
        K::ProjectTenet => StatusSource::Provider(StatusProvider::Tenet),
        K::ProjectMetric => StatusSource::Provider(StatusProvider::Metric),
        K::ThreadDbRow => StatusSource::Provider(StatusProvider::ThreadRow),
        K::ProjectCheckObservation
        | K::ProjectMessage
        | K::IssueComment
        | K::NodeChatTurn
        | K::NodeChatEvent
        | K::TaskChatTurn
        | K::TaskChatEvent
        | K::ProjectImage
        | K::ProjectAttachment
        | K::NodeCall
        | K::TaskCall
        | K::NodeWrite
        | K::TaskWrite
        | K::NodeEra
        | K::ProjectRouteHistoryEntry
        | K::RouteHistoryEntry
        | K::ResponseHistoryEntry
        | K::ProjectResponseHistoryEntry
        | K::ProjectBrowserNetworkRequest
        | K::NodeBrowserNetworkRequest
        | K::TaskBrowserNetworkRequest
        | K::ProjectCodemap
        | K::ProjectImpact
        | K::ProjectMap
        | K::ProjectHome
        | K::ProjectNotices
        | K::ProjectAll
        | K::ProjectCheckResults
        | K::ProjectVcsDiff
        | K::ProjectVcsAncestry
        | K::ProjectVcsLog
        | K::ProjectVcsBlame
        | K::Changed
        | K::NodeDiff
        | K::NodeImpact
        | K::NodeRebase
        | K::ThreadDbSchema
        | K::Db
        | K::ThreadDb
        | K::ProjectEventFeedback
        | K::Operator
        | K::OperatorTransport
        | K::Bug
        | K::Help
        | K::JobSearch
        | K::ProjectSearch
        | K::WorkspaceSearch
        | K::SearchWeb
        | K::NodeSymbols
        | K::ProjectSymbols
        | K::ModelsCatalog
        | K::ModelsLadder
        | K::ModelsSelection
        | K::InferenceFit
        | K::Projects
        | K::Searches
        | K::NodeSearches
        | K::ProjectIssues
        | K::ProjectPullRequests
        | K::Posts
        | K::ProjectPosts
        | K::ProjectTenets
        | K::ProjectQueue
        | K::ProjectHeadlines
        | K::ProjectImages
        | K::ProjectAttachments
        | K::ProjectMessages
        | K::ProjectPreviews
        | K::ProjectMetrics
        | K::ProjectThreads
        | K::ThreadChildren
        | K::ThreadQueue
        | K::ThreadDbTable
        | K::ThreadServices
        | K::ThreadTools
        | K::ThreadTool
        | K::NodeTools
        | K::NodeTool
        | K::ThreadMetrics
        | K::ThreadQuestions
        | K::ThreadBuckets
        | K::ThreadBucket
        | K::NodeScratch
        | K::ThreadScratch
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
        | K::Recipes
        | K::ProjectRecipes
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
        | K::ProjectActions => StatusSource::NoStatus,
        K::ProjectTerminal
        | K::NodeTerminal
        | K::TaskTerminal
        | K::NodeRepl
        | K::ProjectBrowser
        | K::NodeBrowser
        | K::TaskBrowser
        | K::ProjectServiceStatus
        | K::ThreadServiceStatus
        | K::ThreadServiceLog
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
        | K::ModelsAccount
        | K::ModelsUsage
        | K::ModelsSpend
        | K::ModelsEmbeddings
        | K::ModelsSession
        | K::Mcp => StatusSource::Unavailable(UnavailableReason::Live),
        K::Project
        | K::Post
        | K::PostComment
        | K::ProjectRequest
        | K::Thread
        | K::ThreadService
        | K::ThreadQuestion
        | K::IssueExecution
        | K::IssuePreview
        | K::Node
        | K::NodePreview
        | K::NodeProgress
        | K::Task
        | K::NodeBatch
        | K::TaskBatch
        | K::ExecutionOutput
        | K::NodeQuestion
        | K::NodePermission
        | K::TaskPermission
        | K::TaskQuestion
        | K::DbRow
        | K::Grant
        | K::Models
        | K::ModelsDecide
        | K::ModelsEmbed
        | K::ModelsComplete
        | K::ModelsImage
        | K::ModelsSpeak
        | K::ModelsClient
        | K::Inference
        | K::InferenceDeployment
        | K::InferenceModel
        | K::InferenceProfile
        | K::InferenceVerification
        | K::InferenceModelFiles
        | K::InferencePoolHardware
        | K::InferenceTemplate
        | K::InferenceGeneration
        | K::InferenceRun
        | K::Rebuild
        | K::Reporter
        | K::Skill
        | K::ProjectSkill
        | K::Pack
        | K::PackItem
        | K::ProjectReference
        | K::Label
        | K::NodePage
        | K::Recipe
        | K::ProjectRecipe
        | K::Workflow
        | K::ProjectWorkflow
        | K::ProjectService
        | K::ProjectPublication
        | K::Route
        | K::ProjectRoute
        | K::ProjectEvent
        | K::ProjectEventEndpoint
        | K::ProjectEventDelivery
        | K::WorkspaceEvent
        | K::Response
        | K::ProjectResponse
        | K::Agent
        | K::ProjectAgent
        | K::Addon
        | K::ProjectAddon
        | K::Action
        | K::ProjectAction
        | K::StoredSearch
        | K::Settings
        | K::SettingsSection
        | K::ProjectSettings => StatusSource::Unavailable(UnavailableReason::NotImplemented),
    }
}

pub(super) fn normalize(uri: &str, home: &Result<String, String>) -> Result<CairnResource, String> {
    let redirect = cairn_uri::legacy::translate(uri);
    let target = redirect.as_ref().map_or(uri, |r| r.uri.as_str());
    let resolved;
    let target = if is_home_relative_target(target) {
        resolved = resolve_home_relative_against(home.as_ref().map_err(Clone::clone)?, target)
            .ok_or_else(|| "Invalid relative status address.".to_string())?;
        &resolved
    } else {
        target
    };
    let (target, _) = cairn_common::query::normalize_read_target(target)?;
    let resource =
        cairn_uri::parse_uri(&target).ok_or_else(|| "Invalid Cairn status address.".to_string())?;
    cairn_uri::delegate_thread_descendant(resource)
        .map_err(|_| "Invalid Cairn status address.".to_string())
}

pub(crate) async fn read_statuses(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    identities: &[&str],
) -> Vec<Result<String, String>> {
    let home = if identities.iter().any(|uri| is_home_relative_target(uri)) {
        resolve_home_relative_resource_uri(&orch.db, request, "cairn:~").await
    } else {
        Ok(String::new())
    };
    let at = chrono::Utc::now();
    let observed =
        cairn_core::internal::clock::stamp(at.timestamp()).unwrap_or_else(|| at.to_rfc3339());
    let resources = identities
        .iter()
        .map(|uri| {
            normalize(uri, &home)
                .and_then(|resource| target_refusal(request, uri).map_or(Ok(resource), Err))
        })
        .collect::<Vec<_>>();
    let request_status = operator_request_status_allowed(Some((orch, request)), &resources).await;
    let outcomes =
        lookup_statuses_with_authority(Some(request), &orch.db.local, resources, request_status)
            .await;
    outcomes
        .into_iter()
        .map(|outcome| outcome.map(|status| status.explicit(&observed)))
        .collect()
}

pub(super) async fn pointer_suffix(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    source_home: Option<&str>,
    source_project: Option<&str>,
    pointers: super::db_rows::RowPointers,
) -> String {
    let observed = chrono::Utc::now().format("%Y-%m-%d %H:%M");
    let started = std::time::Instant::now();
    let (resolved, omitted) = resolve_pointers(
        PointerViewer::Callback(orch, request),
        &orch.db.local,
        source_home,
        source_project,
        pointers,
        16,
        |_, _| true,
    )
    .await;
    if !resolved.is_empty() {
        cairn_core::internal::callback::answer_timeline::record_phase(
            "pointer_status_batch",
            started.elapsed(),
        );
    }
    let lines = resolved
        .into_iter()
        .filter_map(|(_, spelling, status)| {
            let fact = match status {
                Ok(Status::Fixed) => return None,
                Ok(Status::Fact(fact) | Status::Undated(fact)) => fact,
                _ => "Status unavailable.".to_owned(),
            };
            Some(pointer_line(&spelling, &fact))
        })
        .collect();
    render_pointers(
        &format!("\n\n**Pointer statuses · read {observed} UTC**"),
        lines,
        omitted,
        400,
    )
}

pub(super) const SEED_POINTER_BUDGET_TOKENS: u32 = 1_000;

pub(super) const SEED_POINTER_LOOKUPS: usize = 48;

pub(super) async fn seed_pointer_section(
    db: &LocalDb,
    job_id: &str,
    home: &str,
    pointers: super::db_rows::RowPointers,
    tracked: usize,
    now: i64,
) -> String {
    let (resolved, omitted) = resolve_pointers(
        PointerViewer::SeedJob(job_id),
        db,
        Some(home),
        None,
        pointers,
        SEED_POINTER_LOOKUPS,
        |index, reason| {
            index < tracked
                && reason.is_some_and(|reason| !matches!(reason, UnavailableReason::Live))
        },
    )
    .await;
    let lines = resolved
        .into_iter()
        .filter_map(|(index, spelling, status)| {
            let fact = match status.ok()? {
                Status::Fixed => return None,
                Status::Undated(_) | Status::Unsupported(_) if index >= tracked => return None,
                Status::Fact(fact) | Status::Undated(fact) => fact,
                Status::Unsupported(reason) => {
                    format!("Status unavailable: {}.", reason.message())
                }
                Status::Missing | Status::Denied => "No record at this address.".to_owned(),
                Status::Failed => "Status unavailable: store lookup failed.".to_owned(),
            };
            Some(pointer_line(&spelling, &fact))
        })
        .collect();
    let observed = cairn_core::internal::clock::stamp(now).unwrap_or_else(|| now.to_string());
    render_pointers(
        &format!("## Pointers in this record · read {observed}\n"),
        lines,
        omitted,
        SEED_POINTER_BUDGET_TOKENS,
    )
}

enum PointerViewer<'a> {
    Callback(&'a Orchestrator, &'a McpCallbackRequest),
    SeedJob(&'a str),
}

async fn resolve_pointers(
    viewer: PointerViewer<'_>,
    db: &LocalDb,
    source_home: Option<&str>,
    source_project: Option<&str>,
    pointers: super::db_rows::RowPointers,
    limit: usize,
    keeps_undated: impl Fn(usize, Option<UnavailableReason>) -> bool,
) -> (Vec<(usize, String, Result<Status, String>)>, bool) {
    let home = source_home
        .map(str::to_owned)
        .ok_or_else(|| "Relative pointer has no source home.".to_owned());
    let mut seen = std::collections::BTreeSet::new();
    let mut spellings = Vec::new();
    let mut resources = Vec::new();
    let mut omitted = pointers.incomplete;
    for (index, spelling) in pointers.spellings.into_iter().enumerate() {
        let base = if cairn_uri::project_relative_suffix(&spelling).is_some() {
            source_project
                .map(str::to_owned)
                .map_or_else(|| home.clone(), Ok)
        } else {
            home.clone()
        };
        let resource = normalize(&spelling, &base);
        let identity = match &resource {
            Ok(resource) => match status_source(resource.kind()) {
                StatusSource::NoStatus => continue,
                StatusSource::Provider(provider) => {
                    let (project, key) = scoped_address(resource.clone(), provider);
                    (
                        Some((provider, project.to_ascii_lowercase(), key)),
                        String::new(),
                    )
                }
                StatusSource::Unavailable(reason) if !keeps_undated(index, Some(reason)) => {
                    continue
                }
                StatusSource::Unavailable(_) => (None, resource.to_uri()),
            },
            Err(_) if !keeps_undated(index, None) => continue,
            Err(_) => (None, spelling.clone()),
        };
        if !seen.insert(identity) {
            continue;
        }
        if resources.len() == limit {
            omitted = true;
            break;
        }
        resources.push(resource);
        spellings.push((index, spelling));
    }
    if resources.is_empty() {
        return (Vec::new(), omitted);
    }
    let (caller, request_status) = match viewer {
        PointerViewer::Callback(orch, request) => (
            Some(request),
            operator_request_status_allowed(Some((orch, request)), &resources).await,
        ),
        PointerViewer::SeedJob(job_id) => {
            let allowed = resources
                .iter()
                .any(|resource| matches!(resource, Ok(CairnResource::Request { .. })))
                && seed_job_can_read_request_status(db, job_id).await;
            (None, allowed)
        }
    };
    let statuses = lookup_statuses_with_authority(caller, db, resources, request_status).await;
    let resolved = spellings
        .into_iter()
        .zip(statuses)
        .map(|((index, spelling), status)| (index, spelling, status))
        .collect();
    (resolved, omitted)
}

async fn seed_job_can_read_request_status(db: &LocalDb, job_id: &str) -> bool {
    use cairn_core_base::run_context::{
        project_installation_read_access_in_db, InstallationReadAccess,
    };

    let Ok(Some(project_id)) = db
        .query_text(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (job_id.to_owned(),),
        )
        .await
    else {
        return false;
    };
    matches!(
        project_installation_read_access_in_db(db, &project_id).await,
        Ok(InstallationReadAccess::PersonalWorkspace)
    )
}

fn pointer_line(spelling: &str, fact: &str) -> String {
    let spelling = spelling.replace(|c: char| c.is_control() || c == '`', "�");
    format!("\n- `{spelling}` · {fact}")
}

fn render_pointers(head: &str, lines: Vec<String>, omitted: bool, budget: u32) -> String {
    const OMITTED: &str = "\n- More pointers omitted by scan or output limits.";
    if lines.is_empty() && !omitted {
        return String::new();
    }
    let fits = |text: &str| cairn_tokenize::count(text, cairn_tokenize::Family::V5) <= budget;
    if !omitted {
        let whole = format!("{head}{}", lines.concat());
        if fits(&whole) {
            return whole;
        }
    }
    let mut section = head.to_owned();
    for line in lines {
        if fits(&format!("{section}{line}{OMITTED}")) {
            section.push_str(&line);
        } else if fits(&format!("{head}{line}{OMITTED}")) {
            break;
        }
    }
    section + OMITTED
}

#[derive(Clone)]
pub(super) enum Status {
    Fixed,
    Unsupported(UnavailableReason),
    Fact(String),
    Undated(String),
    Missing,
    Failed,
    Denied,
}

impl Status {
    pub(super) fn explicit(self, observed: &str) -> String {
        match self {
            Self::Fixed => "No status: this address has no independent state.".into(),
            Self::Unsupported(reason) => format!("Status unavailable: {}.", reason.message()),
            Self::Fact(value) | Self::Undated(value) => format!("{value} · read {observed}"),
            Self::Missing | Self::Denied => format!("No record at this address. · read {observed}"),
            Self::Failed => format!("Status unavailable: store lookup failed. · read {observed}"),
        }
    }
}

async fn operator_request_status_allowed(
    caller: Option<(&Orchestrator, &McpCallbackRequest)>,
    resources: &[Result<CairnResource, String>],
) -> bool {
    let Some((orch, request)) = caller else {
        return false;
    };
    resources
        .iter()
        .any(|resource| matches!(resource, Ok(CairnResource::Request { .. })))
        && super::read::require_installation_read(orch, request, "cairn://requests")
            .await
            .is_ok()
}

#[cfg(test)]
pub(super) async fn lookup_statuses(
    caller: Option<&McpCallbackRequest>,
    db: &LocalDb,
    resources: Vec<Result<CairnResource, String>>,
) -> Vec<Result<Status, String>> {
    lookup_statuses_with_authority(caller, db, resources, false).await
}

async fn lookup_statuses_with_authority(
    caller: Option<&McpCallbackRequest>,
    db: &LocalDb,
    resources: Vec<Result<CairnResource, String>>,
    request_status: bool,
) -> Vec<Result<Status, String>> {
    let mut replies = Vec::with_capacity(resources.len());
    let mut projects = BTreeMap::<String, ProjectInputs>::new();
    for (index, resource) in resources.into_iter().enumerate() {
        let resource = match resource {
            Ok(resource) => resource,
            Err(error) => {
                replies.push(Err(error));
                continue;
            }
        };
        if (matches!(resource, CairnResource::Request { .. }) && !request_status)
            || caller.is_some_and(|caller| target_refusal(caller, &resource.to_uri()).is_some())
        {
            replies.push(Ok(Status::Denied));
            continue;
        }
        replies.push(Ok(match status_source(resource.kind()) {
            StatusSource::NoStatus => Status::Fixed,
            StatusSource::Unavailable(reason) => Status::Unsupported(reason),
            StatusSource::Provider(provider) => {
                let (project, key) = scoped_address(resource, provider);
                projects
                    .entry(project)
                    .or_default()
                    .entry((provider, key))
                    .or_default()
                    .push(index);
                Status::Missing
            }
        }));
    }
    if !projects.is_empty() {
        read_project_groups(db, projects, &mut replies).await;
    }
    replies
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Number(i64),
    Text(String),
    Artifact(ArtifactKey),
    ThreadRow(ThreadRowKey),
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ArtifactKey {
    issue: i64,
    execution: i64,
    node: String,
    task_path: Vec<String>,
    name: Option<String>,
}

impl Key {
    fn bind(&self) -> Value {
        match self {
            Self::Number(number) => Value::Integer(*number),
            Self::Text(text) => Value::Text(text.clone()),
            Self::Artifact(_) => unreachable!("artifact coordinates are resolved in stages"),
            Self::ThreadRow(_) => unreachable!("thread rows have their own reader"),
        }
    }
}

type ProjectInputs = BTreeMap<(StatusProvider, Key), Vec<usize>>;
type ProviderInputs = Vec<(String, Key, Vec<usize>)>;

fn scoped_address(resource: CairnResource, provider: StatusProvider) -> (String, Key) {
    match (provider, resource) {
        (StatusProvider::Issue, CairnResource::Issue { project, number }) => {
            (project, Key::Number(number.into()))
        }
        (StatusProvider::Tenet, CairnResource::ProjectTenet { project, key }) => {
            let key = key.parse().map(Key::Number).unwrap_or(Key::Text(key));
            (project, key)
        }
        (StatusProvider::Metric, CairnResource::ProjectMetric { project, name }) => {
            (project, Key::Text(name))
        }
        (StatusProvider::Request, CairnResource::Request { id }) => {
            (String::new(), numbered_key(id))
        }
        (
            StatusProvider::ThreadRow,
            CairnResource::ThreadDbRow {
                project,
                home,
                table,
                pk,
            },
        ) => (
            project,
            Key::ThreadRow(ThreadRowKey::new(&home, &table, pk)),
        ),
        (StatusProvider::CheckRequest, CairnResource::ProjectCheckRequest { project, id }) => {
            (project, numbered_key(id))
        }
        (
            StatusProvider::Artifact,
            CairnResource::NodeArtifact {
                project,
                number,
                exec_seq,
                node_id,
                name,
            },
        ) => artifact_address(project, number, exec_seq, node_id, None, name),
        (
            StatusProvider::Artifact,
            CairnResource::TaskArtifact {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                name,
            },
        ) => artifact_address(project, number, exec_seq, node_id, Some(task_name), name),
        _ => unreachable!("provider declared for an incompatible address"),
    }
}

fn artifact_address(
    project: String,
    number: i32,
    exec_seq: i32,
    node: String,
    task: Option<String>,
    name: Option<String>,
) -> (String, Key) {
    let task_path = task
        .as_deref()
        .map(|path| {
            cairn_uri::task_path_segments(path)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    (
        project,
        Key::Artifact(ArtifactKey {
            issue: number.into(),
            execution: exec_seq.into(),
            node,
            task_path,
            name,
        }),
    )
}

fn numbered_key(segment: String) -> Key {
    cairn_db::storage::address_numbers::parse_number(&segment)
        .and_then(|number| i64::try_from(number).ok())
        .map(Key::Number)
        .unwrap_or(Key::Text(segment))
}

fn write_replies(replies: &mut [Result<Status, String>], indices: Vec<usize>, value: Status) {
    for index in indices {
        replies[index] = Ok(value.clone());
    }
}

async fn read_project_groups(
    db: &LocalDb,
    projects: BTreeMap<String, ProjectInputs>,
    replies: &mut [Result<Status, String>],
) {
    let project_keys: Vec<_> = projects
        .keys()
        .map(|key| vec![Value::Text(key.clone())])
        .collect();
    let project_rows = db
        .read(|conn| {
            Box::pin(async move {
                PROJECT_BY_KEY
                    .fetch_key_set(conn, &project_keys)
                    .await?
                    .into_iter()
                    .map(|rows| match rows.as_slice() {
                        [row] => row.text(1).map(Some),
                        [] => Ok(None),
                        _ => Err(DbError::Row("ambiguous project key".into())),
                    })
                    .collect::<DbResult<Vec<_>>>()
            })
        })
        .await;
    let project_rows = match project_rows {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("Status project lookup failed: {error}");
            for indices in projects.into_values().flat_map(BTreeMap::into_values) {
                write_replies(replies, indices, Status::Failed);
            }
            return;
        }
    };
    let mut groups = BTreeMap::<StatusProvider, ProviderInputs>::new();
    for ((_, inputs), project_id) in projects.into_iter().zip(project_rows) {
        for ((provider, key), indices) in inputs {
            if provider == StatusProvider::Request {
                groups
                    .entry(provider)
                    .or_default()
                    .push((String::new(), key, indices));
            } else if let Some(project_id) = &project_id {
                groups
                    .entry(provider)
                    .or_default()
                    .push((project_id.clone(), key, indices));
            } else {
                write_replies(replies, indices, Status::Missing);
            }
        }
    }
    for (provider, inputs) in groups {
        if provider == StatusProvider::ThreadRow {
            let (rows, indices): (Vec<_>, Vec<_>) = inputs
                .into_iter()
                .map(|(project, key, indices)| match key {
                    Key::ThreadRow(row) => ((project, row), indices),
                    _ => unreachable!("key does not belong to its status provider"),
                })
                .unzip();
            let statuses = super::thread_row_status::read(db, rows).await;
            for (indices, status) in indices.into_iter().zip(statuses) {
                write_replies(replies, indices, status);
            }
            continue;
        }
        let keys = inputs
            .iter()
            .map(|(project, key, _)| (project.clone(), key.clone()))
            .collect();
        let result = db
            .read(move |conn| Box::pin(read_scoped(conn, provider, keys)))
            .await;
        match result {
            Ok(facts) => {
                for ((_, _, indices), fact) in inputs.into_iter().zip(facts) {
                    write_replies(replies, indices, fact.map_or(Status::Missing, Status::Fact));
                }
            }
            Err(error) => {
                log::warn!("Status lookup failed for {provider:?}: {error}");
                for (_, _, indices) in inputs {
                    write_replies(replies, indices, Status::Failed);
                }
            }
        }
    }
}

async fn read_scoped(
    conn: &TrackedConnection,
    provider: StatusProvider,
    inputs: Vec<(String, Key)>,
) -> DbResult<Vec<Option<String>>> {
    if provider == StatusProvider::Artifact {
        return read_artifacts(conn, inputs).await;
    }
    let kind = match provider {
        StatusProvider::Issue => K::Issue,
        StatusProvider::Tenet => K::ProjectTenet,
        StatusProvider::Metric => K::ProjectMetric,
        StatusProvider::Request => K::Request,
        StatusProvider::CheckRequest => K::ProjectCheckRequest,
        StatusProvider::Artifact => unreachable!("artifact uses a job lookup chain"),
        StatusProvider::ThreadRow => unreachable!("thread rows have their own reader"),
    };
    use cairn_db::storage::address_lookup::{
        CHECK_REQUEST_BY_ID, CHECK_REQUEST_BY_NUMBER, ISSUE_BY_NUMBER, METRIC_BY_NAME,
        OPERATOR_REQUEST_BY_ID, OPERATOR_REQUEST_BY_NUMBER, TENET_BY_NUMBER, TENET_BY_SLUG,
    };
    let declared = lookup(kind).statements();
    type StepGroup = (&'static KeyStep, Vec<usize>, Vec<Vec<Value>>);
    let mut by_step = BTreeMap::<&str, StepGroup>::new();
    for (index, (project, key)) in inputs.iter().enumerate() {
        let project = Value::Text(project.clone());
        let (step, binds) = match (provider, key) {
            (StatusProvider::Request, Key::Number(_)) => {
                (&OPERATOR_REQUEST_BY_NUMBER, vec![key.bind()])
            }
            (StatusProvider::Request, Key::Text(_)) => (&OPERATOR_REQUEST_BY_ID, vec![key.bind()]),
            (StatusProvider::CheckRequest, Key::Number(_)) => {
                (&CHECK_REQUEST_BY_NUMBER, vec![key.bind(), project])
            }
            (StatusProvider::CheckRequest, Key::Text(_)) => {
                (&CHECK_REQUEST_BY_ID, vec![key.bind(), project])
            }
            (StatusProvider::Tenet, Key::Number(_)) => {
                (&TENET_BY_NUMBER, vec![project, key.bind()])
            }
            (StatusProvider::Tenet, Key::Text(_)) => (&TENET_BY_SLUG, vec![project, key.bind()]),
            (StatusProvider::Issue, Key::Number(_)) => {
                (&ISSUE_BY_NUMBER, vec![project, key.bind()])
            }
            (StatusProvider::Metric, Key::Text(_)) => (&METRIC_BY_NAME, vec![project, key.bind()]),
            _ => unreachable!("key does not belong to its status provider"),
        };
        if !declared
            .iter()
            .any(|candidate| std::ptr::eq(*candidate, step))
        {
            return Err(DbError::Row(format!(
                "undeclared status key step: {}",
                step.name
            )));
        }
        let (_, indices, keys) = by_step
            .entry(step.name)
            .or_insert_with(|| (step, Vec::new(), Vec::new()));
        indices.push(index);
        keys.push(binds);
    }
    let mut facts = vec![None; inputs.len()];
    let mut by_id = BTreeMap::<Key, Vec<usize>>::new();
    for (_, (step, indices, keys)) in by_step {
        for (index, rows) in indices
            .into_iter()
            .zip(step.fetch_key_set(conn, &keys).await?)
        {
            match rows.as_slice() {
                [row] => {
                    let id = if provider == StatusProvider::Metric {
                        Key::Number(row.i64(1)?)
                    } else {
                        Key::Text(row.text(1)?)
                    };
                    by_id.entry(id).or_default().push(index);
                }
                [] => {}
                _ => facts[index] = Some("Status unavailable: ambiguous address.".into()),
            }
        }
    }
    if provider == StatusProvider::Issue {
        let mut resolved = vec![false; inputs.len()];
        for index in by_id.values().flatten() {
            resolved[*index] = true;
        }
        let misses: Vec<_> = inputs
            .iter()
            .enumerate()
            .filter_map(|(i, (project, key))| {
                if resolved[i] || facts[i].is_some() {
                    return None;
                }
                let Key::Number(number) = key else {
                    return None;
                };
                Some((
                    i,
                    vec![
                        Value::Text(project.clone()),
                        Value::Text(number.to_string()),
                    ],
                ))
            })
            .collect();
        let (indices, keys): (Vec<_>, Vec<_>) = misses.into_iter().unzip();
        let rows = cairn_db::lineage::THREAD_MIGRATED_NUMBER_ALIAS
            .fetch_key_set(conn, &keys)
            .await?;
        for (index, rows) in indices.into_iter().zip(rows) {
            if !rows.is_empty() {
                facts[index] =
                    Some("Status unavailable: this number names a migrated thread.".into());
            }
        }
    }
    let projected: Vec<(Key, String)> = match provider {
        StatusProvider::Issue => crate::issue::dated_lifecycle_rows(conn, text_ids(by_id.keys()))
            .await?
            .into_iter()
            .map(|(id, fact)| (Key::Text(id), fact))
            .collect(),
        StatusProvider::Tenet => crate::tenets::dated_verdict_rows(conn, text_ids(by_id.keys()))
            .await?
            .into_iter()
            .map(|(id, fact)| (Key::Text(id), fact))
            .collect(),
        StatusProvider::Metric => {
            let ids = by_id
                .keys()
                .filter_map(|id| match id {
                    Key::Number(id) => Some(*id),
                    Key::Text(_) | Key::Artifact(_) | Key::ThreadRow(_) => None,
                })
                .collect();
            crate::metrics::dated_reading_rows(conn, ids)
                .await?
                .into_iter()
                .map(|(id, fact)| (Key::Number(id), fact))
                .collect()
        }
        StatusProvider::Request => {
            crate::requests::dated_lifecycle_rows(conn, text_ids(by_id.keys()))
                .await?
                .into_iter()
                .map(|(id, fact)| (Key::Text(id), fact))
                .collect()
        }
        StatusProvider::CheckRequest => {
            crate::check_requests::dated_lifecycle_rows(conn, text_ids(by_id.keys()))
                .await?
                .into_iter()
                .map(|(id, fact)| (Key::Text(id), fact))
                .collect()
        }
        StatusProvider::Artifact => unreachable!("artifact uses a job lookup chain"),
        StatusProvider::ThreadRow => unreachable!("thread rows have their own reader"),
    };
    for (id, fact) in projected {
        for index in by_id.remove(&id).into_iter().flatten() {
            facts[index] = Some(fact.clone());
        }
    }
    Ok(facts)
}

async fn advance(
    conn: &TrackedConnection,
    step: &'static KeyStep,
    current: &mut [Option<String>],
    mut next: impl FnMut(usize, &str) -> Option<Vec<Key>>,
) -> DbResult<()> {
    let mut grouped = BTreeMap::<Vec<Key>, Vec<usize>>::new();
    for (index, id) in current.iter().enumerate() {
        let Some(keys) = id.as_deref().and_then(|id| next(index, id)) else {
            continue;
        };
        grouped.entry(keys).or_default().push(index);
    }
    let keys: Vec<_> = grouped
        .keys()
        .map(|keys| keys.iter().map(Key::bind).collect())
        .collect();
    let rows = step.fetch_key_set(conn, &keys).await?;
    for (indices, rows) in grouped.into_values().zip(rows) {
        let id = match rows.as_slice() {
            [row] => row.opt_text(1)?,
            [] => None,
            _ => return Err(DbError::Row("ambiguous address".into())),
        };
        for index in indices {
            current[index] = id.clone();
        }
    }
    Ok(())
}

async fn advance_thread_segment(
    conn: &TrackedConnection,
    live: &'static KeyStep,
    alias: &'static KeyStep,
    current: &mut [Option<String>],
    next: impl Fn(usize, &str) -> Option<Vec<Key>>,
) -> DbResult<()> {
    let mut unresolved = current.to_vec();
    advance(conn, live, current, &next).await?;
    for (fallback, found) in unresolved.iter_mut().zip(current.iter()) {
        if found.is_some() {
            *fallback = None;
        }
    }
    advance(conn, alias, &mut unresolved, next).await?;
    for (found, fallback) in current.iter_mut().zip(unresolved) {
        if found.is_none() {
            *found = fallback;
        }
    }
    Ok(())
}

pub(super) async fn resolve_threads(
    conn: &TrackedConnection,
    mut current: Vec<Option<String>>,
    homes: &[Option<ThreadHome>],
) -> DbResult<Vec<Option<String>>> {
    use cairn_db::lineage::{
        THREAD_CHILD_ALIAS, THREAD_CHILD_BY_NAME, THREAD_TOP_LEVEL_ALIAS, THREAD_TOP_LEVEL_BY_NAME,
    };
    for (project, home) in current.iter_mut().zip(homes) {
        if home.is_none() {
            *project = None;
        }
    }
    let key = |id: &str, name: &str| vec![Key::Text(id.to_owned()), Key::Text(name.to_owned())];
    let top = |i: usize, id: &str| homes[i].as_ref().map(|home| key(id, home.parts().0));
    advance_thread_segment(
        conn,
        &THREAD_TOP_LEVEL_BY_NAME,
        &THREAD_TOP_LEVEL_ALIAS,
        &mut current,
        top,
    )
    .await?;
    let child = |i: usize, id: &str| {
        homes[i]
            .as_ref()
            .and_then(|home| home.child())
            .map(|name| key(id, name))
    };
    advance_thread_segment(
        conn,
        &THREAD_CHILD_BY_NAME,
        &THREAD_CHILD_ALIAS,
        &mut current,
        child,
    )
    .await?;
    Ok(current)
}

async fn read_artifacts(
    conn: &TrackedConnection,
    inputs: Vec<(String, Key)>,
) -> DbResult<Vec<Option<String>>> {
    use cairn_db::storage::address_lookup::ARTIFACT_LATEST_FOR_JOB;
    let Lookup::Record {
        chain: [_, issue, execution, node, artifact],
        ..
    } = lookup(K::NodeArtifact)
    else {
        unreachable!("node artifact lookup")
    };
    let Lookup::Record {
        chain: [_, _, _, _, task, _],
        ..
    } = lookup(K::TaskArtifact)
    else {
        unreachable!("task artifact lookup")
    };
    let (mut current, coords): (Vec<_>, Vec<_>) = inputs
        .into_iter()
        .map(|(project, key)| {
            let Key::Artifact(coords) = key else {
                unreachable!("artifact coordinates")
            };
            (Some(project), coords)
        })
        .unzip();
    let id_key = |id: &str| Key::Text(id.to_string());
    let homes: Vec<_> = coords
        .iter()
        .map(|coord| {
            match cairn_uri::NodeAddress::new(
                coord.issue as i32,
                coord.execution as i32,
                &coord.node,
            ) {
                cairn_uri::NodeAddress::Thread { home } => Some(home),
                cairn_uri::NodeAddress::Node { .. } => None,
            }
        })
        .collect();
    let projects = current.clone();
    advance(conn, issue, &mut current, |i, id| {
        homes[i]
            .is_none()
            .then(|| vec![id_key(id), Key::Number(coords[i].issue)])
    })
    .await?;
    advance(conn, execution, &mut current, |i, id| {
        homes[i]
            .is_none()
            .then(|| vec![id_key(id), Key::Number(coords[i].execution)])
    })
    .await?;
    advance(conn, node, &mut current, |i, id| {
        homes[i]
            .is_none()
            .then(|| vec![id_key(id), Key::Text(coords[i].node.clone())])
    })
    .await?;
    if homes.iter().any(Option::is_some) {
        let mut threads = resolve_threads(conn, projects, &homes).await?;
        advance(
            conn,
            &cairn_db::storage::address_lookup::THREAD_SESSION_JOB,
            &mut threads,
            |_, id| Some(vec![id_key(id)]),
        )
        .await?;
        for (index, thread) in threads.into_iter().enumerate() {
            if homes[index].is_some() {
                current[index] = thread;
            }
        }
    }
    let depth = coords
        .iter()
        .map(|coord| coord.task_path.len())
        .max()
        .unwrap_or(0);
    for generation in 0..depth {
        advance(conn, task, &mut current, |i, id| {
            coords[i]
                .task_path
                .get(generation)
                .map(|segment| vec![id_key(id), Key::Text(segment.clone())])
        })
        .await?;
    }
    advance(conn, artifact, &mut current, |i, id| {
        coords[i]
            .name
            .as_ref()
            .map(|name| vec![id_key(id), Key::Text(name.clone())])
    })
    .await?;
    advance(conn, &ARTIFACT_LATEST_FOR_JOB, &mut current, |i, id| {
        coords[i].name.is_none().then(|| vec![id_key(id)])
    })
    .await?;
    let ids = current
        .iter()
        .flatten()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let facts: BTreeMap<_, _> = crate::node::dated_artifact_rows(conn, ids.into_iter().collect())
        .await?
        .into_iter()
        .collect();
    Ok(current
        .into_iter()
        .map(|id| id.and_then(|id| facts.get(&id).cloned()))
        .collect())
}

fn text_ids<'a>(ids: impl Iterator<Item = &'a Key>) -> Vec<String> {
    ids.filter_map(|id| match id {
        Key::Text(id) => Some(id.clone()),
        Key::Number(_) | Key::Artifact(_) | Key::ThreadRow(_) => None,
    })
    .collect()
}

pub(super) fn label(text: &str) -> String {
    text.split_whitespace()
        .flat_map(|word| word.chars().chain(std::iter::once(' ')))
        .filter(|ch| !ch.is_control())
        .take(100)
        .collect::<String>()
        .trim_end()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pointer_authorization_uses_canonical_addresses_and_masks_denial() {
        use cairn_common::protocol::DispatchOrigin;
        use cairn_core::internal::callback::api_client;
        use cairn_db::storage::served_api::ServedApiClient;

        let db = cairn_core_base::storage::migrated_test_db("pointer-admission.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p', 'default', 'P', 'prj', '/tmp/prj', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, closed_at)
                 VALUES ('i', 'p', 2, 'Private fact', 'closed', 1, 1, 1704067200);",
        )
        .await
        .unwrap();
        let orch = crate::test_support::test_orchestrator(db);
        let mut viewer = McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: String::new(),
            run_id: None,
            tool: "read_batch".into(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        };
        let candidates = || {
            let mut row = super::super::db_rows::RowPointers::default();
            row.spellings = vec!["cairn:@/2".into(), "cairn:@/3".into()];
            row
        };
        let project = Some("cairn://p/prj");
        let allowed = pointer_suffix(&orch, &viewer, None, project, candidates()).await;
        assert!(allowed.contains("Private fact"), "{allowed}");
        let client = ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: "Viewer".into(),
            key_hash: String::new(),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        };
        viewer.origin = Some(DispatchOrigin::ApiClient(Box::new(
            api_client::origin(&client).unwrap(),
        )));
        let mut row = candidates();
        row.spellings.push("cairn://db/projects/p".into());
        let suffix = pointer_suffix(&orch, &viewer, None, project, row).await;
        assert!(suffix.contains("`cairn:@/2` · Private fact"), "{suffix}");
        let targets = ["cairn://db/projects/p", "cairn://p/prj/3"];
        let thread = cairn_core::threads::testing::seed_record(&orch.db.local, "secret").await;
        thread
            .execute(
                "INSERT INTO journal(kind, note) VALUES ('watch', 'Private')",
                (),
            )
            .await
            .unwrap();
        let rows = [1, 9].map(|id| {
            normalize(
                &format!("cairn://p/records/secret/db/journal/{id}"),
                &Ok(String::new()),
            )
        });
        for status in lookup_statuses(Some(&viewer), &orch.db.local, rows.into()).await {
            assert!(matches!(status, Ok(Status::Denied)));
        }
        assert!(target_refusal(&viewer, targets[0]).is_some());
        assert!(target_refusal(&viewer, targets[1]).is_none());
        let statuses = lookup_statuses(
            Some(&viewer),
            &orch.db.local,
            targets
                .iter()
                .map(|uri| normalize(uri, &Ok(String::new())))
                .collect(),
        )
        .await;
        assert!(matches!(statuses[0], Ok(Status::Denied)));
        assert!(matches!(statuses[1], Ok(Status::Missing)));
        let tails: Vec<_> = suffix
            .lines()
            .filter_map(|line| {
                targets.iter().find_map(|target| {
                    let spelling = if *target == targets[1] {
                        "cairn:@/3"
                    } else {
                        target
                    };
                    line.strip_prefix(&format!("- `{spelling}` · "))
                })
            })
            .collect();
        assert_eq!(tails, ["Status unavailable.", "Status unavailable."]);

        viewer.origin = None;
        let mut many = candidates();
        many.spellings.clear();
        for number in 10..=26 {
            many.spellings.push(format!("cairn:@/{number}"));
            many.spellings.push(format!("cairn://p/prj/{number}"));
        }
        let capped = pointer_suffix(&orch, &viewer, None, project, many).await;
        assert_eq!(
            capped.matches("Status unavailable.").count(),
            16,
            "{capped}"
        );
        assert!(capped.contains("`cairn:@/25`"), "{capped}");
        assert!(!capped.contains("cairn:@/26"), "{capped}");
        assert!(!capped.contains("cairn://p/prj"), "{capped}");
        assert!(capped.contains("More pointers omitted"), "{capped}");

        let mut refs: Vec<String> = (0..60).map(|n| format!("cairn:bogus/{n}")).collect();
        let seeded = |refs: &[String]| {
            let mut found = super::super::db_rows::RowPointers::default();
            found.collect_refs(refs);
            found
        };
        let home = "cairn://p/prj/topic";
        let bogus = seed_pointer_section(
            &orch.db.local,
            "not-needed",
            home,
            seeded(&refs),
            refs.len(),
            1,
        )
        .await;
        assert!(bogus.is_empty(), "{bogus}");
        refs.push("cairn://p/prj/2".into());
        let section = seed_pointer_section(
            &orch.db.local,
            "not-needed",
            home,
            seeded(&refs),
            refs.len(),
            1,
        )
        .await;
        assert!(
            section.contains("`cairn://p/prj/2` · Private fact"),
            "{section}"
        );
        assert!(!section.contains("omitted"), "{section}");
    }

    #[test]
    fn pointer_suffix_counts_finished_output_and_omits_whole_lines() {
        let first = "\n- `cairn://p/cairn/1` · closed · changed 2025-01-01".to_owned();
        let huge = format!(
            "\n- `cairn://p/cairn/metrics/{}` · Status unavailable.",
            "測".repeat(2000)
        );
        let last = "\n- `cairn://p/cairn/2` · closed · changed 2025-01-01".to_owned();
        let head = "\n\n**Pointer statuses · read 2026-12-20 17:00 UTC**";
        let suffix = render_pointers(head, vec![first.clone(), huge, last.clone()], false, 400);
        assert!(suffix.contains(&first));
        assert!(suffix.contains(&last), "one oversized line hides no other");
        assert!(!suffix.contains("測"));
        assert!(suffix.ends_with("More pointers omitted by scan or output limits."));
        assert!(cairn_tokenize::count(&suffix, cairn_tokenize::Family::V5) <= 400);
        assert!(render_pointers(head, vec![], false, 400).is_empty());

        let normal = format!("{first} after a somewhat longer title than its neighbours");
        let tight = cairn_tokenize::count(
            &format!("{head}{first}{last}\n- More pointers omitted by scan or output limits."),
            cairn_tokenize::Family::V5,
        );
        let ordered = render_pointers(
            head,
            vec![first.clone(), normal.clone(), last.clone()],
            false,
            tight,
        );
        assert!(ordered.contains(&first) && !ordered.contains(&normal));
        assert!(
            !ordered.contains(&last),
            "nothing is admitted past the first line that ran out of room: {ordered}"
        );
        assert!(render_pointers(head, vec![normal.clone()], true, tight).contains(&normal));
    }

    #[test]
    fn providers_use_declared_record_lookups() {
        let samples = cairn_uri::samples::every_resource_variant();
        for &kind in K::ALL {
            if let StatusSource::Provider(provider) = status_source(kind) {
                if provider == StatusProvider::ThreadRow {
                    use cairn_db::storage::address_lookup::{
                        EDGE_STEPS, THREAD_HEADLINE_BY_ID, THREAD_INTENT_BY_ID,
                        THREAD_JOURNAL_BY_ID,
                    };
                    for step in [
                        &THREAD_INTENT_BY_ID,
                        &THREAD_JOURNAL_BY_ID,
                        &THREAD_HEADLINE_BY_ID,
                    ] {
                        assert!(EDGE_STEPS.iter().any(|edge| std::ptr::eq(*edge, step)));
                    }
                } else {
                    assert!(matches!(lookup(kind), Lookup::Record { .. }), "{kind:?}");
                }
                let sample = samples
                    .iter()
                    .find(|sample| sample.resource.kind() == kind)
                    .unwrap_or_else(|| panic!("missing sample for {kind:?}"));
                let uri = sample.resource.to_uri();
                let resource = normalize(&uri, &Ok(String::new())).unwrap();
                assert_eq!(resource.kind(), kind, "{uri}");
                let _ = scoped_address(resource, provider);
            }
        }
    }
}
