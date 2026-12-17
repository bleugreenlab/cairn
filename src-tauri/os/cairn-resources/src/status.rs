//! Store-backed snapshots of the facts an address names.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::home::{
    is_home_relative_target, resolve_home_relative_against, resolve_home_relative_resource_uri,
};
use cairn_db::storage::address_lookup::{lookup, KeyStep, Lookup, PROJECT_BY_KEY};
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::Value;
use cairn_uri::{CairnResource, ResourceKind as K};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum StatusProvider {
    Issue,
    Artifact,
    Request,
    CheckRequest,
    Tenet,
    Metric,
}

#[derive(Clone, Copy)]
enum UnavailableReason {
    Live,
    NotImplemented,
    ThreadRowCutover,
}

impl UnavailableReason {
    fn message(self) -> &'static str {
        match self {
            Self::Live => "no stored status",
            Self::NotImplemented => "not implemented for this address kind",
            Self::ThreadRowCutover => "thread-row status unavailable until cutover",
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
        K::ThreadDbRow => StatusSource::Unavailable(UnavailableReason::ThreadRowCutover),
        K::ProjectCheckObservation
        | K::ProjectMessage
        | K::OperatorMessage
        | K::IssueComment
        | K::NodeChatTurn
        | K::NodeChatEvent
        | K::TaskChatTurn
        | K::TaskChatEvent
        | K::ProjectImage
        | K::ProjectAttachment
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
        | K::ProjectMap
        | K::ProjectHome
        | K::ProjectNotices
        | K::ProjectCheckResults
        | K::ProjectVcsDiff
        | K::ProjectVcsAncestry
        | K::ProjectVcsLog
        | K::ProjectVcsBlame
        | K::Changed
        | K::NodeDiff
        | K::NodeRebase
        | K::ThreadDbSchema
        | K::Db
        | K::ThreadDb
        | K::ProjectEventFeedback
        | K::Operator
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
        | K::ProjectCamps
        | K::ProjectCampMembers
        | K::ProjectCampPosts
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
        | K::ThreadMetrics
        | K::ThreadQuestions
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
        | K::NodeCalls
        | K::NodeWakes
        | K::NodeChecks
        | K::NodeCheckRequests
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
        | K::ProjectCamp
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
        | K::Action
        | K::ProjectAction
        | K::StoredSearch
        | K::Settings
        | K::ProjectSettings => StatusSource::Unavailable(UnavailableReason::NotImplemented),
    }
}

fn normalize(uri: &str, home: &Result<String, String>) -> Result<CairnResource, String> {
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
    let mut replies = Vec::with_capacity(identities.len());
    let mut projects = BTreeMap::<String, ProjectInputs>::new();
    for (index, uri) in identities.iter().enumerate() {
        let resource = match normalize(uri, &home) {
            Ok(resource) => resource,
            Err(error) => {
                replies.push(Err(error));
                continue;
            }
        };
        replies.push(Ok(match status_source(resource.kind()) {
            StatusSource::NoStatus => "No status: this address has no independent state.".into(),
            StatusSource::Unavailable(reason) => {
                format!("Status unavailable: {}.", reason.message())
            }
            StatusSource::Provider(provider) => {
                let (project, key) = scoped_address(resource, provider);
                projects
                    .entry(project)
                    .or_default()
                    .entry((provider, key))
                    .or_default()
                    .push(index);
                String::new()
            }
        }));
    }
    let mut stores = HashMap::<_, (Arc<LocalDb>, BTreeMap<_, _>)>::new();
    for (project, inputs) in projects {
        let db = if project.is_empty() {
            orch.db.local.clone()
        } else {
            orch.db.for_project(&project).await
        };
        stores
            .entry(Arc::as_ptr(&db) as usize)
            .or_insert_with(|| (db, BTreeMap::new()))
            .1
            .insert(project, inputs);
    }
    for (_, (db, projects)) in stores {
        read_project_groups(&db, projects, &observed, &mut replies).await;
    }
    replies
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Number(i64),
    Text(String),
    Artifact(ArtifactKey),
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

fn write_replies(
    replies: &mut [Result<String, String>],
    indices: Vec<usize>,
    value: &str,
    observed: &str,
) {
    for index in indices {
        replies[index] = Ok(format!("{value} · read {observed}"));
    }
}

async fn read_project_groups(
    db: &LocalDb,
    projects: BTreeMap<String, ProjectInputs>,
    observed: &str,
    replies: &mut [Result<String, String>],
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
                write_replies(
                    replies,
                    indices,
                    "Status unavailable: store lookup failed.",
                    observed,
                );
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
                write_replies(replies, indices, "No record at this address.", observed);
            }
        }
    }
    for (provider, inputs) in groups {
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
                    write_replies(
                        replies,
                        indices,
                        fact.as_deref().unwrap_or("No record at this address."),
                        observed,
                    );
                }
            }
            Err(error) => {
                log::warn!("Status lookup failed for {provider:?}: {error}");
                for (_, _, indices) in inputs {
                    write_replies(
                        replies,
                        indices,
                        "Status unavailable: store lookup failed.",
                        observed,
                    );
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
                    Key::Text(_) | Key::Artifact(_) => None,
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
    };
    for (id, fact) in projected {
        for index in by_id.remove(&id).into_iter().flatten() {
            facts[index] = Some(fact.clone());
        }
    }
    Ok(facts)
}

/// Resolve one generation of the address chain. Shared prefixes and aliases
/// feed the same bound key only once, regardless of how many targets use it.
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
            _ => return Err(DbError::Row("ambiguous artifact address".into())),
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
    let mut threads: Vec<_> = current
        .iter()
        .zip(&homes)
        .map(|(id, home)| if home.is_some() { id.clone() } else { None })
        .collect();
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
        use cairn_db::lineage::{
            THREAD_CHILD_ALIAS, THREAD_CHILD_BY_NAME, THREAD_TOP_LEVEL_ALIAS,
            THREAD_TOP_LEVEL_BY_NAME,
        };
        let top = |i: usize, id: &str| {
            homes[i]
                .as_ref()
                .map(|home| vec![id_key(id), id_key(home.parts().0)])
        };
        advance_thread_segment(
            conn,
            &THREAD_TOP_LEVEL_BY_NAME,
            &THREAD_TOP_LEVEL_ALIAS,
            &mut threads,
            top,
        )
        .await?;
        let child = |i: usize, id: &str| {
            homes[i]
                .as_ref()
                .and_then(|home| home.parts().1)
                .map(|name| vec![id_key(id), id_key(name)])
        };
        advance_thread_segment(
            conn,
            &THREAD_CHILD_BY_NAME,
            &THREAD_CHILD_ALIAS,
            &mut threads,
            child,
        )
        .await?;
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
        Key::Number(_) | Key::Artifact(_) => None,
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

    #[test]
    fn providers_use_declared_record_lookups() {
        let samples = cairn_uri::samples::every_resource_variant();
        for &kind in K::ALL {
            if let StatusSource::Provider(provider) = status_source(kind) {
                assert!(matches!(lookup(kind), Lookup::Record { .. }), "{kind:?}");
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
