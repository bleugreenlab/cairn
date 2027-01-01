use cairn_common::query::{encode_query_params, split_target_query, QueryParam};
use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
use cairn_uri::{canonical_project, parse_uri, CairnResource};
use serde_json::{json, Value};

use super::log::{record, PageCall, PageCallOutcome, PageCallVerb};
use super::store::{load_page, PageAddress, PageOwner, PageRow};
use cairn_common::protocol::{ApiClientOrigin, DispatchOrigin};
use cairn_core::internal::callback::api_client;
use cairn_core::internal::callback::read_policy::{
    is_run_less_readable, RUN_LESS_HOST_READ_REFUSAL,
};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::sql_policy::{
    referenced_tables, sql_identifiers, validate_read_only_sql, CatalogEntry,
};
use cairn_core::threads::namespace::{query_all, SqlSource};
use cairn_core_base::run_context::{project_installation_read_access, InstallationReadAccess};
use cairn_core_base::storage::RowExt;
use turso_ast::{Cmd, Stmt};
use turso_parser::parser::Parser;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageReadPurpose {
    Read,
    SubscribeOpen,
    SubscribeRefresh,
}

impl PageReadPurpose {
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "read" => Self::Read,
            "subscribe-open" => Self::SubscribeOpen,
            "subscribe-refresh" => Self::SubscribeRefresh,
            _ => return None,
        })
    }

    fn verb(self) -> PageCallVerb {
        match self {
            Self::Read => PageCallVerb::Read,
            Self::SubscribeOpen | Self::SubscribeRefresh => PageCallVerb::Subscribe,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PageReadRequest {
    pub project_id: String,
    pub page: String,
    pub version: i32,
    pub paths: Vec<String>,
    pub include_bodies: bool,
    pub purpose: PageReadPurpose,
    pub reader: PageReader,
}

pub(crate) const PAGE_READ_ORIGIN: &str = "page";

pub(crate) fn is_page_read(request: &McpCallbackRequest) -> bool {
    request.payload.get("_cairn_origin").and_then(Value::as_str) == Some(PAGE_READ_ORIGIN)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageReader {
    FrameViewer,
    OwnerBadge,
    Operator,
    BrowserOperator,
    EnrolledRemote(Box<DispatchOrigin>),
    InstallationWorker(Box<PageReader>),
    Agent(AgentReader),
    Client(Box<ApiClientOrigin>),
    Unattributed(UnattributedReader),
    Unrepresentable(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnattributedReader {
    NoOrigin,
    UnverifiedLocal,
    RelayedRunLessProcess,
}

impl UnattributedReader {
    fn as_str(self) -> &'static str {
        match self {
            Self::NoOrigin => "no_origin",
            Self::UnverifiedLocal => "unverified_local",
            Self::RelayedRunLessProcess => "relayed_run_less_process",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentReader {
    pub run_id: String,
    pub home: String,
}

impl PageReader {
    pub async fn for_request(orch: &Orchestrator, request: &McpCallbackRequest) -> Self {
        let reader = Self::for_viewer(orch, request).await;
        if matches!(
            orch.installation_read_access(request).await,
            Ok(InstallationReadAccess::PersonalWorkspace)
        ) {
            Self::InstallationWorker(Box::new(reader))
        } else {
            reader
        }
    }

    async fn for_viewer(orch: &Orchestrator, request: &McpCallbackRequest) -> Self {
        if matches!(request.origin, Some(DispatchOrigin::BrowserOperator)) {
            return Self::BrowserOperator;
        }
        if let Some(origin @ DispatchOrigin::EnrolledRemoteClient { .. }) = &request.origin {
            return Self::EnrolledRemote(Box::new(origin.clone()));
        }
        if request.is_desktop_operator() {
            return Self::Operator;
        }
        if let Some(client) = request.api_client() {
            return Self::Client(Box::new(client.clone()));
        }
        if request.relayed_run_less_process().is_some() {
            return Self::Unattributed(UnattributedReader::RelayedRunLessProcess);
        }
        if request.is_unverified_local() {
            return Self::Unattributed(UnattributedReader::UnverifiedLocal);
        }
        let Some(run_id) = request.run_id.as_deref().filter(|run| !run.is_empty()) else {
            return Self::Unattributed(UnattributedReader::NoOrigin);
        };
        match cairn_core_base::run_context::authenticated_agent_for_run(&orch.db, run_id).await
        {
            Ok(agent) => Self::Agent(AgentReader {
                run_id: agent.run_id,
                home: agent.home,
            }),
            Err(error) => Self::Unrepresentable(format!(
                "the reading run `{run_id}` does not resolve to an agent ({error}), so its read grants cannot be intersected with the page's; the page's reads are refused rather than run with its owner's authority alone"
            )),
        }
    }

    pub(crate) fn actor(&self) -> Option<Value> {
        match self {
            Self::FrameViewer | Self::OwnerBadge => None,
            Self::EnrolledRemote(origin) => match origin.as_ref() {
                DispatchOrigin::EnrolledRemoteClient {
                    enrollment_id,
                    principal,
                    ..
                } => Some(json!({
                    "kind": "enrolled_remote_client",
                    "enrollmentId": enrollment_id,
                    "principal": principal,
                })),
                _ => None,
            },
            Self::Operator => Some(json!({ "kind": "desktop_operator" })),
            Self::BrowserOperator => Some(json!({ "kind": "browser_operator" })),
            Self::InstallationWorker(reader) => reader.actor(),
            Self::Agent(agent) => Some(json!({
                "kind": "agent",
                "node": agent.home,
                "run_id": agent.run_id,
            })),
            Self::Client(client) => Some(json!({
                "kind": "client",
                "client_id": client.client_id,
                "label": client.label,
                "uri": api_client::uri(client),
            })),
            Self::Unattributed(origin) => Some(json!({
                "kind": "unattributed",
                "origin": origin.as_str(),
            })),
            Self::Unrepresentable(_) => Some(json!({
                "kind": "unattributed",
                "origin": "unresolved_run",
            })),
        }
    }

    pub(crate) fn viewer(&self) -> &Self {
        match self {
            Self::InstallationWorker(reader) => reader,
            _ => self,
        }
    }

    fn target_refusal(&self, target: &PageTarget) -> Option<String> {
        match self {
            Self::Client(client) => api_client::origin_read_target_refusal(client, &target.uri),
            Self::Operator | Self::BrowserOperator => None,
            Self::EnrolledRemote(origin) => {
                (!matches!(origin.as_ref(), DispatchOrigin::EnrolledRemoteClient { .. }))
                    .then(|| "this viewer has no verified remote origin".into())
            }
            Self::InstallationWorker(_) if matches!(target.store, PageStore::App) => None,
            Self::InstallationWorker(reader) => reader.target_refusal(target),
            _ if matches!(target.store, PageStore::App) => Some(
                "this viewer has no installation authority to read the application database".into(),
            ),
            Self::FrameViewer | Self::OwnerBadge | Self::Agent(_) => None,
            Self::Unattributed(_) => {
                (!is_run_less_readable(&target.uri)).then(|| RUN_LESS_HOST_READ_REFUSAL.to_owned())
            }
            Self::Unrepresentable(why) => Some(why.clone()),
        }
    }

    pub(crate) fn narrow(&self, targets: &[PageTarget]) -> Result<(), Vec<String>> {
        let refusals: Vec<_> = targets
            .iter()
            .filter_map(|target| {
                self.target_refusal(target)
                    .map(|why| format!("{}: {why}", target.uri))
            })
            .collect();
        if refusals.is_empty() {
            Ok(())
        } else {
            Err(refusals)
        }
    }
}

#[derive(Debug, Clone)]
pub struct PageLogEvent {
    pub project_id: String,
    pub page: String,
    pub version: i32,
    pub verb: PageCallVerb,
    pub outcome: PageCallOutcome,
    pub targets: Vec<String>,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageCallError {
    BadRequest(String),
    Refused(String),
    Failed(String),
}

impl std::fmt::Display for PageCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadRequest(message) | Self::Refused(message) | Self::Failed(message) => {
                f.write_str(message)
            }
        }
    }
}

pub(super) struct ResolvedPage {
    pub(super) address: PageAddress,
    pub(super) project_id: String,
    pub(super) owner: PageOwner,
    pub(super) row: PageRow,
}

pub(super) async fn resolve(
    orch: &Orchestrator,
    project_id: &str,
    page: &str,
    version: i32,
) -> Result<ResolvedPage, PageCallError> {
    let address = PageAddress::parse(page).map_err(PageCallError::BadRequest)?;
    let db = orch.db.for_project(&address.project).await;
    let owning_project = cairn_core_base::run_context::project_id_by_key(&db, &address.project)
        .await
        .map_err(PageCallError::BadRequest)?;
    if owning_project != project_id {
        return Err(PageCallError::BadRequest(format!(
            "{page} belongs to project `{}`, not to the project this call names",
            address.project
        )));
    }
    let (owner, row) = load_page(&db, &address, Some(version))
        .await
        .map_err(PageCallError::BadRequest)?
        .ok_or_else(|| {
            PageCallError::BadRequest(format!("{} has no version {version}", address.uri()))
        })?;
    Ok(ResolvedPage {
        address,
        project_id: owning_project,
        owner,
        row,
    })
}

// WHY: Only admit app tables that announce their writes; otherwise subscriptions silently go stale.
pub const PAGE_APP_TABLES: &[&str] = &[
    "issues",
    "comments",
    "messages",
    "threads",
    "executions",
    "jobs",
    "tenets",
    "posts",
    "artifacts",
    "metrics",
    "metric_readings",
    "issue_criteria",
];

#[doc(hidden)]
pub const ROWS_ONLY: &str = "a page reads only database rows: its thread's tables (cairn:~/db/<table>, cairn:~/db/<table>/<pk>), the application database read-only (cairn://db/<table>), or ?sql= over either, through useRows, useRow and useQuery. Anything else (an https API, vcs history, transcripts, any other resource) reaches a page as rows a service writes: a service method reads the source on the service's schedule, or when an agent calls it, and writes rows to the thread's database, and the page shows those rows. A call the page itself makes cannot fetch the source: it reads and writes only the page's owning thread's database";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PageStore {
    Thread {
        project: String,
        home: cairn_uri::ThreadHome,
    },
    App,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PageReadShape {
    Rows { table: String },
    Row { table: String },
    Sql { sql: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageTarget {
    pub uri: String,
    pub(crate) store: PageStore,
    pub(crate) shape: PageReadShape,
}

pub fn gate_targets(
    address: &PageAddress,
    paths: &[String],
) -> Result<Vec<PageTarget>, Vec<String>> {
    gate_targets_at(
        &address.home_uri(),
        &address.project,
        address.thread_home().is_some(),
        paths,
    )
}

fn gate_targets_at(
    home: &str,
    project: &str,
    has_thread: bool,
    paths: &[String],
) -> Result<Vec<PageTarget>, Vec<String>> {
    let owner_project = canonical_project(project);
    let mut allowed = Vec::with_capacity(paths.len());
    let mut refusals = Vec::new();
    for path in paths {
        let target = path.trim();
        match gate_target(home, &owner_project, has_thread, target) {
            Ok(target) => allowed.push(target),
            Err(why) => refusals.push(format!("{target}: {why}")),
        }
    }
    if refusals.is_empty() {
        Ok(allowed)
    } else {
        Err(refusals)
    }
}

fn gate_target(
    home: &str,
    owner_project: &str,
    has_thread: bool,
    target: &str,
) -> Result<PageTarget, String> {
    let resolved = if cairn_core::internal::resource_support::home::is_home_relative_target(target)
    {
        if !has_thread && target.starts_with("cairn:~/db") {
            return Err(
                "a draft page has no thread database; its thread adopts it first, and then cairn:~/db is that thread's"
                    .to_string(),
            );
        }
        cairn_core::internal::resource_support::home::resolve_home_relative_against(home, target)
            .ok_or_else(|| format!("could not resolve against the page's owner {home}"))?
    } else {
        target.to_string()
    };
    let split = split_target_query(&resolved)?;
    let resource = match parse_uri(&split.identity) {
        Some(resource) => cairn_uri::delegate_thread_descendant(resource)?,
        None => return Err(ROWS_ONLY.to_string()),
    };
    let sql = split
        .params
        .iter()
        .find(|param| param.key == "sql")
        .map(|param| param.value.clone());
    let catalog =
        || format!("a database's catalog and schema are for agents, not pages; {ROWS_ONLY}");
    let thread = |project: String, home: &cairn_uri::ThreadHome| -> Result<PageStore, String> {
        if canonical_project(&project) == owner_project {
            Ok(PageStore::Thread {
                project: owner_project.to_string(),
                home: home.clone(),
            })
        } else {
            Err(format!(
                "a page reads thread databases in its own project ({owner_project}), not in {project}"
            ))
        }
    };
    let (store, shape) = match resource {
        CairnResource::ThreadDbTable {
            project,
            home,
            table,
        } => (thread(project, &home)?, PageReadShape::Rows { table }),
        CairnResource::ThreadDbRow {
            project,
            home,
            table,
            ..
        } => (thread(project, &home)?, PageReadShape::Row { table }),
        CairnResource::ThreadDb { project, home } => match sql {
            Some(sql) => (thread(project, &home)?, PageReadShape::Sql { sql }),
            None => return Err(catalog()),
        },
        CairnResource::DbTable { table } => (PageStore::App, PageReadShape::Rows { table }),
        CairnResource::DbRow { table, .. } => (PageStore::App, PageReadShape::Row { table }),
        CairnResource::Db => match sql {
            Some(sql) => (PageStore::App, PageReadShape::Sql { sql }),
            None => return Err(catalog()),
        },
        CairnResource::ThreadDbSchema { .. } => return Err(catalog()),
        _ => return Err(ROWS_ONLY.to_string()),
    };
    if let (PageStore::App, PageReadShape::Rows { table } | PageReadShape::Row { table }) =
        (&store, &shape)
    {
        if let Some(refusal) = app_table_refusal(table) {
            return Err(refusal);
        }
    }
    let uri = with_page_params(&split.identity, split.params);
    Ok(PageTarget { uri, store, shape })
}

fn app_table_refusal(table: &str) -> Option<String> {
    (!PAGE_APP_TABLES
        .iter()
        .any(|admitted| admitted.eq_ignore_ascii_case(table)))
    .then(|| {
        format!(
            "`{table}` is not an application table a page reads: a page's read re-runs only when its own table announces a change, and the tables that announce one to pages are {}",
            PAGE_APP_TABLES.join(", ")
        )
    })
}

// WHY: Emit `sql` last because the query parser consumes the remainder verbatim.
fn with_page_params(identity: &str, params: Vec<QueryParam>) -> String {
    let mut kept = Vec::with_capacity(params.len() + 1);
    let mut sql = None;
    for param in params {
        match param.key.as_str() {
            "format" => {}
            "sql" => sql = Some(param),
            _ => kept.push(param),
        }
    }
    kept.push(QueryParam {
        key: "format".to_string(),
        value: "json".to_string(),
    });
    kept.extend(sql);
    format!("{identity}?{}", encode_query_params(&kept))
}

pub(crate) async fn target_scope(
    orch: &Orchestrator,
    target: &PageTarget,
) -> Result<Value, PageCallError> {
    let tables: Option<Vec<String>> = match &target.shape {
        PageReadShape::Rows { table } | PageReadShape::Row { table } => Some(vec![table.clone()]),
        PageReadShape::Sql { sql } => match &target.store {
            PageStore::App => {
                let sql = parsed_app_sql(sql)?;
                Some(statement_tables(&orch.db.local, &sql).await?)
            }
            PageStore::Thread { project, home } => {
                let store = orch
                    .resources()
                    .open_thread_store(orch, project, home)
                    .await
                    .map_err(PageCallError::Failed)?;
                Some(statement_tables(&store, sql).await?)
            }
        },
    };
    Ok(match &target.store {
        PageStore::Thread { home, .. } => {
            json!({ "store": "thread", "thread": home.path(), "tables": tables })
        }
        PageStore::App => {
            if let Some(refusal) = tables
                .iter()
                .flatten()
                .find_map(|table| app_table_refusal(table))
            {
                return Err(PageCallError::Refused(format!("{}: {refusal}", target.uri)));
            }
            json!({ "store": "app", "tables": tables })
        }
    })
}

fn parsed_app_sql(sql: &str) -> Result<String, PageCallError> {
    validate_read_only_sql(sql).map_err(PageCallError::Refused)?;
    let mut parser = Parser::new(sql.as_bytes());
    let Some(
        command @ (Cmd::Stmt(Stmt::Select(_))
        | Cmd::Explain(Stmt::Select(_))
        | Cmd::ExplainQueryPlan {
            stmt: Stmt::Select(_),
            ..
        }),
    ) = parser
        .next_cmd()
        .map_err(|error| PageCallError::Refused(error.to_string()))?
    else {
        return Err(PageCallError::Refused(
            "application page queries require a read-only SELECT".into(),
        ));
    };
    if parser
        .next_cmd()
        .map_err(|error| PageCallError::Refused(error.to_string()))?
        .is_some()
    {
        return Err(PageCallError::Refused(
            "application page queries require one statement".into(),
        ));
    }
    let normalized = turso_parser::render_with_implicit_spelling(&command).ok_or_else(|| {
        PageCallError::Refused("could not verify the application page query".into())
    })?;
    if sql_identifiers(&normalized).iter().any(|name| {
        let name = name.to_ascii_lowercase();
        name.starts_with("sqlite_") || name.starts_with("pragma_") || name == "btree_dump"
    }) {
        return Err(PageCallError::Refused(
            "the application database catalog is not an application table a page reads".into(),
        ));
    }
    Ok(normalized)
}

async fn statement_tables(db: &dyn SqlSource, sql: &str) -> Result<Vec<String>, PageCallError> {
    let catalog = query_all(
        db,
        "SELECT name, type, sql FROM sqlite_schema WHERE type IN ('table', 'view')",
        (),
        |row| {
            Ok(CatalogEntry {
                name: row.text(0)?,
                view_sql: if row.text(1)? == "view" {
                    row.text(2).ok()
                } else {
                    None
                },
            })
        },
    )
    .await
    .map_err(|error| {
        PageCallError::Failed(format!(
            "the tables this SQL reads could not be named: {error}"
        ))
    })?;
    Ok(referenced_tables(sql, &catalog))
}

pub async fn dispatch_as_owner(
    orch: &Orchestrator,
    project_id: &str,
    targets: &[String],
    include_bodies: bool,
) -> String {
    dispatch_rows(
        orch,
        DispatchOrigin::PageOwnerRead {
            project_id: project_id.to_owned(),
        },
        targets,
        include_bodies,
    )
    .await
}

async fn dispatch_rows(
    orch: &Orchestrator,
    origin: DispatchOrigin,
    targets: &[String],
    include_bodies: bool,
) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        cwd: String::new(),
        run_id: None,
        tool: "read_batch".to_string(),
        payload: json!({
            "paths": targets,
            "include_bodies": include_bodies,
            "_cairn_origin": PAGE_READ_ORIGIN,
        }),
        tool_use_id: None,
        thread_id: None,
        origin: Some(origin),
        callback_id: None,
    };
    orch.callbacks().read_for_page_owner(orch, &request).await
}

pub fn envelope_or_error(raw: &str) -> Result<ReadBatchEnvelope, String> {
    serde_json::from_str(raw).map_err(|_| {
        format!("the read did not complete, and a page's read cannot wait on a permission answer: {raw}")
    })
}

fn segment_errors(envelope: &ReadBatchEnvelope) -> Vec<String> {
    envelope
        .segments
        .iter()
        .filter(|segment| segment.kind == SegmentKind::Error)
        .map(|segment| segment.uri.clone())
        .collect()
}

pub(super) async fn log_call(
    orch: &Orchestrator,
    page: &ResolvedPage,
    actor: &Value,
    verb: PageCallVerb,
    targets: &[String],
    outcome: PageCallOutcome,
    detail: &str,
) {
    let uri = page.address.uri();
    let call = PageCall {
        project_id: &page.project_id,
        page_artifact_id: &page.row.id,
        page_uri: &uri,
        page_version: page.row.version,
        actor,
        verb,
        targets,
        outcome,
        detail,
    };
    if let Err(error) = record(&orch.db.local, &call).await {
        log::warn!("page call for {uri} was not logged: {error}");
    }
}

pub async fn page_read(
    orch: &Orchestrator,
    request: &PageReadRequest,
    actor: &Value,
) -> Result<Value, PageCallError> {
    if request.paths.is_empty() {
        return Err(PageCallError::BadRequest(
            "page_read requires a non-empty `paths` array".to_string(),
        ));
    }
    let page = resolve(orch, &request.project_id, &request.page, request.version).await?;
    let verb = request.purpose.verb();
    let reader_actor = request.reader.actor();
    let actor = if matches!(request.reader, PageReader::EnrolledRemote(_)) {
        actor
    } else {
        reader_actor.as_ref().unwrap_or(actor)
    };
    let gated = gate_targets(&page.address, &request.paths);
    let (raw, envelope, scopes, targets) = match read_rows(
        orch,
        &page.project_id,
        gated,
        &request.reader,
        request.include_bodies,
    )
    .await
    {
        Ok(rows) => rows,
        Err(error) => {
            let outcome = match error {
                PageCallError::Refused(_) => PageCallOutcome::Refused,
                _ => PageCallOutcome::Error,
            };
            log_call(
                orch,
                &page,
                actor,
                verb,
                &request.paths,
                outcome,
                &error.to_string(),
            )
            .await;
            return Err(error);
        }
    };

    if request.purpose != PageReadPurpose::SubscribeRefresh {
        let errors = segment_errors(&envelope);
        let (outcome, detail) = if errors.is_empty() {
            (
                PageCallOutcome::Ok,
                format!("{} target(s) read", targets.len()),
            )
        } else {
            (
                PageCallOutcome::Error,
                format!("{} target(s) failed: {}", errors.len(), errors.join(", ")),
            )
        };
        log_call(orch, &page, actor, verb, &targets, outcome, &detail).await;
    }
    Ok(json!({ "result": raw, "reminders": [], "scopes": scopes }))
}

async fn read_rows(
    orch: &Orchestrator,
    project_id: &str,
    gated: Result<Vec<PageTarget>, Vec<String>>,
    reader: &PageReader,
    include_bodies: bool,
) -> Result<(String, ReadBatchEnvelope, Vec<Value>, Vec<String>), PageCallError> {
    let targets = gated
        .and_then(|targets| reader.narrow(&targets).map(|()| targets))
        .map_err(|refusals| PageCallError::Refused(refusals.join("\n")))?;
    if targets
        .iter()
        .any(|target| matches!(target.store, PageStore::App))
    {
        match project_installation_read_access(&orch.db, project_id).await {
            Ok(InstallationReadAccess::PersonalWorkspace) => {}
            Ok(_) => {
                return Err(PageCallError::Refused(
                    "This page belongs to a team project and cannot read the application database."
                        .into(),
                ));
            }
            Err(reason) => {
                return Err(PageCallError::Refused(format!(
                    "Could not verify the page's application database scope: {reason}"
                )));
            }
        }
    }
    let mut scopes = Vec::with_capacity(targets.len());
    for target in &targets {
        scopes.push(target_scope(orch, target).await?);
    }
    let targets: Vec<_> = targets.into_iter().map(|target| target.uri).collect();
    let raw = match reader {
        PageReader::EnrolledRemote(origin)
            if !matches!(
                origin.as_ref(),
                DispatchOrigin::EnrolledRemoteClient {
                    acts_as_desktop: true,
                    ..
                }
            ) =>
        {
            let DispatchOrigin::EnrolledRemoteClient {
                enrollment_id,
                principal,
                ..
            } = origin.as_ref()
            else {
                return Err(PageCallError::Refused(
                    "this viewer has no verified remote origin".into(),
                ));
            };
            let origin = DispatchOrigin::EnrolledRemoteClient {
                enrollment_id: enrollment_id.clone(),
                principal: principal.clone(),
                page_project_id: Some(project_id.to_owned()),
                acts_as_desktop: false,
            };
            dispatch_rows(orch, origin, &targets, include_bodies).await
        }
        _ => dispatch_as_owner(orch, project_id, &targets, include_bodies).await,
    };
    let envelope = envelope_or_error(&raw).map_err(PageCallError::Failed)?;
    Ok((raw, envelope, scopes, targets))
}

pub(super) async fn resolve_inline_thread(
    orch: &Orchestrator,
    project_id: &str,
    thread: &str,
) -> Result<(String, cairn_uri::ThreadHome), PageCallError> {
    let (project, home) = parse_uri(thread)
        .as_ref()
        .and_then(cairn_uri::thread_root)
        .filter(|(project, home)| cairn_uri::build_thread_uri(project, home) == thread)
        .ok_or_else(|| PageCallError::BadRequest("expected a canonical thread URI".into()))?;
    let db = orch.db.for_project(&project).await;
    let owning_project = cairn_core_base::run_context::project_id_by_key(&db, &project)
        .await
        .map_err(PageCallError::BadRequest)?;
    if owning_project != project_id {
        return Err(PageCallError::BadRequest(format!(
            "{thread} does not belong to the project this call names"
        )));
    }
    let resolved = cairn_core_base::threads::address::resolve_thread_home(&db, &project, &home)
        .await
        .map_err(|error| PageCallError::Failed(error.to_string()))?
        .ok_or_else(|| PageCallError::BadRequest(format!("No thread found at {thread}")))?;
    Ok((project, resolved.canonical_home))
}

pub async fn inline_page_read(
    orch: &Orchestrator,
    project_id: &str,
    thread: &str,
    paths: &[String],
    include_bodies: bool,
    reader: &PageReader,
) -> Result<Value, PageCallError> {
    if paths.is_empty() {
        return Err(PageCallError::BadRequest(
            "inline_page_read requires a non-empty `paths` array".into(),
        ));
    }
    let (project, home) = resolve_inline_thread(orch, project_id, thread).await?;
    let thread = cairn_uri::build_thread_uri(&project, &home);
    let gated = gate_targets_at(&thread, &project, true, paths);
    let (raw, _, scopes, _) = read_rows(orch, project_id, gated, reader, include_bodies).await?;
    Ok(json!({ "result": raw, "reminders": [], "scopes": scopes }))
}

pub async fn page_log_event(
    orch: &Orchestrator,
    event: &PageLogEvent,
    actor: &Value,
) -> Result<(), PageCallError> {
    let page = resolve(orch, &event.project_id, &event.page, event.version).await?;
    let uri = page.address.uri();
    record(
        &orch.db.local,
        &PageCall {
            project_id: &page.project_id,
            page_artifact_id: &page.row.id,
            page_uri: &uri,
            page_version: page.row.version,
            actor,
            verb: event.verb,
            targets: &event.targets,
            outcome: event.outcome,
            detail: &event.detail,
        },
    )
    .await
    .map_err(PageCallError::Failed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::served_api::ServedApiClient;

    #[test]
    fn a_client_reader_is_refused_a_pages_database_rows() {
        let client = api_client::origin(&ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: "dig".into(),
            key_hash: "hash".into(),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        })
        .unwrap();
        let page = PageAddress::parse("cairn://p/prj/t/roadmap/pages/board").unwrap();
        let targets = gate_targets(&page, &["cairn:~/db/attempts".into()]).unwrap();
        assert_eq!(
            PageReader::Client(Box::new(client)).narrow(&targets),
            Err(vec![format!(
                "{}: {}",
                targets[0].uri,
                api_client::DB_READ_REFUSAL
            )])
        );
    }
}
