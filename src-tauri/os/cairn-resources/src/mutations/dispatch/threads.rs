//! First-class thread resource mutations.

use super::super::{build_failure, payload_non_empty_str};
use super::append_payload;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::thread_name::validate_thread_name;
use cairn_uri::CairnResource;

use super::headlines;
use crate::db_rows;
use cairn_core::internal::resource_support::sql_rows::PayloadUse;
use cairn_core::internal::resource_support::sql_rows::TableShape;

/// A thread payload's `model`: an atomic `{backend, model}` selection, or a
/// bare model name that carries no provider (an empty backend, which
/// [`cairn_core::threads::crud::create_with_admission`] reads as none named).
fn thread_model_selection(
    value: &serde_json::Value,
) -> Result<cairn_core::models::ModelSelection, String> {
    fn non_empty(value: Option<&serde_json::Value>) -> Option<&str> {
        value
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }
    let (backend, model) = match value {
        serde_json::Value::String(_) => ("", non_empty(Some(value))),
        serde_json::Value::Object(selection) => {
            if let Some(key) = selection
                .keys()
                .find(|key| !matches!(key.as_str(), "backend" | "model"))
            {
                return Err(format!(
                    "payload.model takes only backend and model, not '{key}'"
                ));
            }
            let backend = non_empty(selection.get("backend")).ok_or(
                "payload.model.backend must name the provider, e.g. {backend: \"agy\", model: \"gemini-4-neon\"}",
            )?;
            (backend, non_empty(selection.get("model")))
        }
        _ => ("", None),
    };
    let model =
        model.ok_or("payload.model must be a model name or a {backend, model} selection")?;
    Ok(cairn_core::models::ModelSelection::new(
        backend,
        cairn_core::models::Model::new(model),
    ))
}
use cairn_core::threads::crud::by_home as thread_by_home;
use cairn_core::threads::db_store::{
    apply_write, police, split_write_sql, RowAction, RowKey, RowTarget, WriteScope, WriteStatement,
};

fn thread_db_refusal(project: &str, home: &cairn_uri::ThreadHome, issue: Option<i32>) -> String {
    let name = home.path();
    let to = issue.map(|n| n.to_string()).unwrap_or_else(|| "N".into());
    format!(
        "cairn://p/{project}/{name}/db is thread '{name}'s own store. Only that thread, the tasks it spawns, and the operator (through a page it owns or the app's database browser) may write it, and anyone may read it with `?sql=`. A node of an issue can be granted row writes on named tables: ask {name} (cairn://p/{project}/{name}) to patch its db with {{grant:{{tables:[...], to:\"cairn://p/{project}/{to}\"}}}}."
    )
}

enum Writer {
    Owner,
    Grantee(cairn_core::threads::db_grants::DbGrant),
}

impl Writer {
    fn require_table(&self, scope: &WriteScope, table: &str) -> Result<(), String> {
        let Self::Grantee(grant) = self else {
            return Ok(());
        };
        if !cairn_core::internal::resource_support::sql_schema::is_cairn_owned(
            &table.to_ascii_lowercase(),
        ) && grant
            .tables
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(table))
        {
            return Ok(());
        }
        Err(format!(
            "{} holds a grant on {} for {}; `{table}` is not among them. Ask {} to extend it.",
            grant.issue_uri,
            scope.db_root(),
            grant
                .tables
                .iter()
                .map(|t| format!("`{t}`"))
                .collect::<Vec<_>>()
                .join(", "),
            scope.home.path()
        ))
    }

    fn summary(&self, scope: &WriteScope, summary: String) -> String {
        match self {
            Self::Owner => summary,
            Self::Grantee(grant) => format!(
                "{summary} (under {}'s grant to {}; recorded as {})",
                scope.home.path(),
                grant.issue_uri,
                scope
                    .attribution
                    .as_ref()
                    .expect("grantee attribution")
                    .node
            ),
        }
    }
}

fn statement_params(
    value: Option<&serde_json::Value>,
    statement_count: usize,
) -> Result<Vec<Vec<cairn_db::turso::Value>>, String> {
    let Some(value) = value else {
        return Ok(vec![Vec::new(); statement_count]);
    };
    let serde_json::Value::Array(values) = value else {
        return Err("payload.params must be an array".into());
    };

    let array_count = values.iter().filter(|value| value.is_array()).count();
    if array_count != 0 && array_count != values.len() {
        return Err("payload.params cannot mix parameter values and per-statement arrays; pass one array per statement: params:[[...],[...],[...]]".into());
    }
    if array_count == 0 {
        if statement_count != 1 {
            return Err(format!(
                "payload.params is a flat array, but SQL contains {statement_count} statements; pass one array per statement: params:[[...],[...],[...]]"
            ));
        }
        return values
            .iter()
            .map(sql_param)
            .collect::<Result<Vec<_>, _>>()
            .map(|params| vec![params]);
    }
    if values.len() != statement_count {
        return Err(format!(
            "payload.params contains {} statement parameter arrays, but SQL contains {statement_count} statements",
            values.len()
        ));
    }
    values
        .iter()
        .map(|value| {
            value
                .as_array()
                .expect("all values were classified as arrays")
                .iter()
                .map(sql_param)
                .collect::<Result<Vec<_>, _>>()
        })
        .collect()
}

fn sql_param(value: &serde_json::Value) -> Result<cairn_db::turso::Value, String> {
    cairn_core::internal::resource_support::sql_rows::sql_param(value)
        .map_err(|error| format!("payload.params: {error}"))
}

async fn owning_thread_id(
    db: &cairn_db::storage::LocalDb,
    job_id: &str,
) -> Result<Option<String>, String> {
    db.query_text(
        "SELECT COALESCE(j.thread_id, parent.thread_id) FROM jobs j LEFT JOIN jobs parent ON parent.id = j.parent_job_id WHERE j.id = ?1",
        (job_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Ownership remains unchanged; an issue grant admits only typed row writes.
async fn thread_write_scope(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<(WriteScope, Writer), String> {
    use cairn_core::internal::mcp::handlers::run_context::{
        lookup_home_uri_routed, lookup_run_routed,
    };
    let (db, project_id) = project_id(orch, project).await?;
    let thread = thread_by_home(&db, &project_id, home).await?;
    let mut scope = WriteScope {
        home: cairn_core::threads::crud::home_of(&thread),
        thread_id: thread.id,
        project_id,
        project: cairn_uri::canonical_project(project),
        attribution: None,
    };
    if acting_thread_id(orch, request, project, &db, &scope.project_id)
        .await
        .as_deref()
        == Some(scope.thread_id.as_str())
    {
        return Ok((scope, Writer::Owner));
    }
    let mut issue_number = None;
    if request.row_write_origin().is_none()
        && request
            .run_id
            .as_deref()
            .is_some_and(|id| orch.project_services.runs.get(id).is_none())
    {
        if let Ok((context, context_db)) = lookup_run_routed(&orch.db, request).await {
            if cairn_uri::canonical_project(&context.project_key) == scope.project {
                issue_number = context.issue_number;
                let issue_id = match context.issue_id {
                    Some(id) => Some(id),
                    None => context_db.query_one(
                        "SELECT COALESCE(j.issue_id, parent.issue_id) FROM jobs j LEFT JOIN jobs parent ON parent.id = j.parent_job_id WHERE j.id = ?1",
                        (context.job_id,),
                        |row| {
                            use cairn_core::internal::storage::RowExt;
                            row.opt_text(0)
                        },
                    ).await.map_err(|e| e.to_string())?,
                };
                if let Some(issue_id) = issue_id {
                    if let Some(grant) =
                        cairn_core::threads::db_grants::live_for(&db, &scope.thread_id, &issue_id)
                            .await
                            .map_err(|e| e.to_string())?
                    {
                        let node = lookup_home_uri_routed(&orch.db, request).await?;
                        scope.attribution = Some(cairn_core::threads::db_store::GrantAttribution {
                            grant_id: grant.id.clone(),
                            issue: grant.issue_uri.clone(),
                            node,
                            run_id: request.run_id.clone(),
                        });
                        return Ok((scope, Writer::Grantee(grant)));
                    }
                }
            }
        }
    }
    Err(thread_db_refusal(project, home, issue_number))
}

/// The thread a write acts in, from exactly one source: an operator's row
/// write acts for the one thread its typed origin names (a page's owner, or the
/// thread the database browser is showing; only Rust sets it, and it never
/// looks for a run), a project service's call acts for the thread its
/// delegation names (a service's own standing run acts for none), and any other
/// run acts in its own thread.
async fn acting_thread_id(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    db: &cairn_db::storage::LocalDb,
    project_id: &str,
) -> Option<String> {
    use cairn_core::internal::project_services::authority::ServiceRunRole;
    if let Some(origin) = request.row_write_origin() {
        return Some(origin.owner_thread_id.clone());
    }
    let run_id = request.run_id.as_deref()?;
    if let Some(service) = orch.project_services.runs.get(run_id) {
        let ServiceRunRole::Delegated { scope, .. } = &service.role else {
            return None;
        };
        if service.project_key != cairn_uri::canonical_project(project) {
            return None;
        }
        let home = scope.writable_thread()?;
        return thread_by_home(db, project_id, home)
            .await
            .ok()
            .map(|thread| thread.id);
    }
    run_thread_id(orch, request).await
}

/// The thread that owns the asking run's own job, resolved from the run's
/// context (never from anything the request body says).
pub(super) async fn run_thread_id(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<String> {
    let (context, context_db) =
        cairn_core::internal::mcp::handlers::run_context::lookup_run_routed(&orch.db, request)
            .await
            .ok()?;
    owning_thread_id(&context_db, &context.job_id)
        .await
        .ok()
        .flatten()
}

/// The canonical home of the run's own thread, including a task spawned by
/// its session. An issue's parent thread is deliberately not an acting thread.
pub(super) async fn run_thread_home(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<String> {
    let (context, db) =
        cairn_core::internal::mcp::handlers::run_context::lookup_run_routed(&orch.db, request)
            .await
            .ok()?;
    let thread_id = owning_thread_id(&db, &context.job_id).await.ok()??;
    let (project, home) = db
        .read(move |conn| {
            let thread_id = thread_id.clone();
            Box::pin(async move { cairn_db::lineage::home_for_thread_conn(conn, &thread_id).await })
        })
        .await
        .ok()??;
    Some(cairn_uri::build_thread_uri(&project, &home))
}

/// A child thread's line to its parent (tenet 1510): both addresses, and what
/// delivering to the parent needs.
pub(super) struct ReportingLine {
    pub(super) child: String,
    pub(super) parent: String,
    parent_id: String,
    project: String,
}

impl ReportingLine {
    /// Deliver `content` to the parent as a message from the asking run,
    /// through the one funnel every agent's append to a thread takes, so it
    /// wakes the parent as a peer message and carries the child's provenance.
    /// Returns the message's canonical URI.
    pub(super) async fn send_to_parent(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        content: &str,
    ) -> Result<String, String> {
        let id = cairn_core::internal::mcp::handlers::messages::append_thread_message(
            orch,
            request,
            &self.project,
            &self.parent_id,
            content,
        )
        .await?;
        let number = orch
            .db
            .for_project(&self.project)
            .await
            .query_opt_i64(
                "SELECT number FROM messages WHERE id = ?1",
                cairn_db::turso::params![id.as_str()],
            )
            .await
            .map_err(|error| error.to_string())?;
        Ok(match number {
            Some(number) => cairn_core::internal::mcp::handlers::messages::message_uri(
                &self.project,
                number as u64,
            ),
            None => format!("{}/messages (message {id})", self.parent),
        })
    }
}

#[cfg(test)]
thread_local! {
    /// Makes the reporting-line read fail, so a test can show that a read
    /// error refuses the write instead of routing it to the operator.
    pub(super) static REPORTING_LINE_READ_FAILS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// When the asking run is a child thread's session or one of its tasks
/// (tenet 1510): its line to its parent. A child reports to its parent, so the
/// acts that reach the operator on a top-level thread's behalf (a
/// `cairn://operator` claim, a tenet proposal) are carried to the parent as a
/// message instead.
///
/// This chooses between two recipients, so it never falls to the more
/// privileged one on an error: `Ok(None)` only when the run is proven not to
/// report to a parent (no run, or a job whose reporting line, read by the one
/// walk `cairn_db::lineage::reporting_line_conn` that also routes questions
/// and failures, is the operator's), and any failed read is an `Err` that
/// refuses the write with nothing sent.
pub(super) async fn child_reporting_line(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<ReportingLine>, String> {
    let unread = |error: String| {
        format!(
            "Refused: your reporting line could not be read ({error}), so it is not known whether this goes to the operator or to a parent thread. Nothing was sent; retry the write."
        )
    };
    if request.run_id.as_deref().is_none_or(str::is_empty) {
        return Ok(None);
    }
    let (context, db) =
        cairn_core::internal::mcp::handlers::run_context::lookup_run_routed(&orch.db, request)
            .await
            .map_err(unread)?;
    #[cfg(test)]
    if REPORTING_LINE_READ_FAILS.with(std::cell::Cell::get) {
        return Err(unread("injected read failure".to_string()));
    }
    let job_id = context.job_id.clone();
    let line = db
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move { cairn_db::lineage::reporting_line_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| unread(error.to_string()))?;
    let cairn_db::lineage::ReportingLine::Parent {
        child_thread_id: thread_id,
        parent_thread_id: parent_id,
    } = line
    else {
        return Ok(None);
    };
    let read_thread = thread_id.clone();
    let (project, home) = db
        .read(move |conn| {
            let thread_id = read_thread.clone();
            Box::pin(async move { cairn_db::lineage::home_for_thread_conn(conn, &thread_id).await })
        })
        .await
        .map_err(|error| unread(error.to_string()))?
        .ok_or_else(|| unread(format!("child thread {thread_id} has no home")))?;
    let parent = home
        .parent_home()
        .ok_or_else(|| unread(format!("child thread {thread_id} reads as top-level")))?;
    Ok(Some(ReportingLine {
        child: cairn_uri::build_thread_uri(&project, &home),
        parent: cairn_uri::build_thread_uri(&project, &parent),
        parent_id,
        project,
    }))
}

/// The thread a write acts for, by id and name, if it acts for one.
pub(super) async fn acting_thread(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
) -> Option<(String, String)> {
    let (db, project_id) = project_id(orch, project).await.ok()?;
    let acting = acting_thread_id(orch, request, project, &db, &project_id).await?;
    // The asking thread may live in another project (a thread in A moving B's
    // queued issues), so its name is looked up wherever the thread is, not in
    // the target's list. The id is what a grant matches; the name is display.
    let mut name = None;
    for db in orch.db.all_dbs().await {
        if let Ok(Some(found)) = db
            .query_opt_text("SELECT name FROM threads WHERE id = ?1", (acting.clone(),))
            .await
        {
            name = Some(found);
            break;
        }
    }
    let name = name.unwrap_or_else(|| acting.clone());
    Some((acting, name))
}

/// The thread a write acts for, by id and name, only when that thread belongs
/// to `project` itself. Membership is checked by id in the project's own
/// database: a thread of another project that happens to share a name never
/// qualifies.
pub(super) async fn acting_thread_in_project(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
) -> Option<(String, String)> {
    let (db, project_id) = project_id(orch, project).await.ok()?;
    let acting = acting_thread_id(orch, request, project, &db, &project_id).await?;
    let name = db
        .query_opt_text(
            "SELECT name FROM threads WHERE id = ?1 AND project_id = ?2",
            (acting.clone(), project_id),
        )
        .await
        .ok()
        .flatten()?;
    Some((acting, name))
}

/// Issue `number` of `project`'s semantic parent, as its row stands now.
pub(super) struct IssueParents {
    pub(super) has_issue_parent: bool,
    /// The parent thread's name, when the issue hangs from a thread.
    pub(super) thread: Option<String>,
}

impl IssueParents {
    pub(super) fn is_unparented(&self) -> bool {
        !self.has_issue_parent && self.thread.is_none()
    }
}

/// [`IssueParents`] of issue `number`, or `None` when there is no such issue
/// (the filing's own resolution reports that).
pub(super) async fn issue_parents(
    orch: &Orchestrator,
    project: &str,
    number: i32,
) -> Result<Option<IssueParents>, String> {
    let db = orch.db.for_project(project).await;
    let key = cairn_uri::canonical_project(project);
    db.read(move |conn| {
        let key = key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT i.parent_issue_id, i.parent_thread_id, t.name FROM issues i
                       JOIN projects p ON p.id = i.project_id
                       LEFT JOIN threads t ON t.id = i.parent_thread_id
                      WHERE p.key = ?1 AND i.number = ?2",
                    cairn_db::turso::params![key.as_str(), number],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            use cairn_core::internal::storage::RowExt;
            let has_issue_parent = row.opt_text(0)?.is_some();
            // A thread edge whose thread row is unreadable still counts as a
            // parent: adoption must never paper over an existing edge.
            let thread = match (row.opt_text(1)?, row.opt_text(2)?) {
                (Some(_), Some(name)) => Some(name),
                (Some(id), None) => Some(id),
                (None, _) => None,
            };
            Ok(Some(IssueParents {
                has_issue_parent,
                thread,
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// A structured row write's payload: a column map, absent meaning empty.
fn row_payload(item: &ChangeItem) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    match item.payload.as_ref() {
        None | Some(serde_json::Value::Null) => Ok(serde_json::Map::new()),
        Some(serde_json::Value::Object(map)) => Ok(map.clone()),
        Some(_) => Err("the payload is a column map: {column: value, ...}".to_string()),
    }
}

/// The query a structured write's target carries. The resource parser drops
/// it, so it is read off the raw target, the way the browser's
/// `return_content` is.
fn target_query(item: &ChangeItem) -> Result<Vec<cairn_common::query::QueryParam>, String> {
    item.target
        .split_once('?')
        .map(|(_, query)| cairn_common::query::parse_query_params(query))
        .transpose()
        .map(Option::unwrap_or_default)
}

/// A row write that takes no query refuses one rather than ignoring it: a
/// `where=` on an append or a row URI would otherwise read as a filter that
/// did nothing.
fn refuse_target_query(item: &ChangeItem, form: &str) -> Result<(), String> {
    if target_query(item)?.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{form} takes no query; where= scopes only a patch or delete of a table's collection URI"
        ))
    }
}

/// The live shape of the table a structured write names, from the owning
/// thread's store.
async fn write_target_shape(scope: &WriteScope, table: &str) -> Result<TableShape, String> {
    let root = scope.db_root();
    if table == cairn_uri::RESERVED_TABLE_SEGMENT {
        return Err(cairn_uri::reserved_table_segment_refusal(&root));
    }
    let db = cairn_core::threads::db_store::open(&scope.thread_id).await?;
    cairn_core::internal::resource_support::sql_rows::load_shape(&db, table)
        .await
        .map_err(cairn_core::threads::db_store::sanitize_error)?
        .ok_or_else(|| cairn_core::internal::resource_support::sql_rows::no_table(&root, table))
}

pub(super) async fn project_id(
    orch: &Orchestrator,
    project: &str,
) -> Result<(std::sync::Arc<cairn_db::storage::LocalDb>, String), String> {
    let db = orch.db.for_project(project).await;
    let id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project).await?;
    Ok((db, id))
}

async fn mutate_db_grant(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    scope: &WriteScope,
    payload: &serde_json::Map<String, serde_json::Value>,
    dry_run: bool,
) -> ResourceMutationResult<String> {
    use cairn_core::threads::db_grants;
    let granting = payload.contains_key("grant");
    let operation = if granting { "grant" } else { "revoke" };
    let body = payload
        .get(operation)
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                format!("payload.{operation} must be an object"),
            )
        })?;
    if let Some(key) = body
        .keys()
        .find(|key| !matches!(key.as_str(), "to" | "tables"))
    {
        return Err(build_failure(
            index,
            item,
            format!("{operation} takes only to and tables, not {key}"),
        ));
    }
    let to = body
        .get("to")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| build_failure(index, item, "to must be an issue URI: cairn://p/P/N"))?;
    let target = cairn_uri::parse_uri(to)
        .ok_or_else(|| build_failure(index, item, "to must be an issue URI: cairn://p/P/N"))?;
    let (project, number) = match target {
        CairnResource::Issue { project, number } => (project, number),
        CairnResource::Node {
            project, number, ..
        } => {
            return Err(build_failure(
                index,
                item,
                format!(
                "grants go to an issue so every node of it, including re-runs, holds them: use {}",
                cairn_uri::build_issue_uri(&project, number)
            ),
            ));
        }
        _ => {
            return Err(build_failure(
                index,
                item,
                "grants go to an issue: use cairn://p/P/N",
            ))
        }
    };
    if cairn_uri::canonical_project(&project) != scope.project {
        return Err(build_failure(
            index,
            item,
            format!(
                "a grant stays inside its project; {to} is in {project}, this database is in {}",
                scope.project
            ),
        ));
    }
    let db = orch.db.for_project(&scope.project).await;
    let issue = cairn_core::issues::crud::get_by_number(&db, &scope.project_id, number)
        .await
        .map_err(|e| build_failure(index, item, e.to_string()))?
        .ok_or_else(|| build_failure(index, item, format!("Issue {to} not found")))?;
    if issue.status.is_finished() {
        return Err(build_failure(
            index,
            item,
            format!("Issue {to} is resolved; grants require an unresolved issue"),
        ));
    }
    let tables = match body.get("tables") {
        Some(value) => {
            let values = value.as_array().filter(|v| !v.is_empty()).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    "tables must be a non-empty array of table names",
                )
            })?;
            let mut tables = Vec::new();
            for value in values {
                let table = value
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        build_failure(index, item, "each table must be a non-empty string")
                    })?;
                if cairn_core::internal::resource_support::sql_schema::is_cairn_owned(
                    &table.to_ascii_lowercase(),
                ) {
                    return Err(build_failure(index, item, format!(
                        "`{table}` is Cairn-owned; a grant never permits writes to Cairn-owned tables"
                    )));
                }
                // Revocation must work even after an owner drops the table.
                if granting {
                    let shape = write_target_shape(scope, table)
                        .await
                        .map_err(|e| build_failure(index, item, e))?;
                    tables.push(shape.table);
                } else {
                    tables.push(table.to_string());
                }
            }
            Some(tables)
        }
        None if granting => return Err(build_failure(index, item, "grant.tables is required")),
        None => None,
    };
    let by = if request.row_write_origin().is_some() {
        "operator".to_string()
    } else {
        cairn_core::internal::mcp::handlers::run_context::lookup_home_uri_routed(&orch.db, request)
            .await
            .map_err(|e| build_failure(index, item, e))?
    };
    let table_names = tables
        .as_ref()
        .map(|t| t.join(", "))
        .unwrap_or_else(|| "all granted tables".into());
    let uri = scope.db_root();
    if dry_run {
        return Ok(format!(
            "Would {operation} {to} row writes on {table_names} of {uri}"
        ));
    }
    let thread_id = scope.thread_id.clone();
    let issue_id = issue.id;
    db.write(move |conn| {
        let thread_id = thread_id.clone();
        let issue_id = issue_id.clone();
        let tables = tables.clone();
        let by = by.clone();
        Box::pin(async move {
            if granting {
                db_grants::grant(
                    conn,
                    &thread_id,
                    &issue_id,
                    tables.as_deref().expect("grant tables"),
                    &by,
                )
                .await?;
            } else {
                db_grants::revoke(conn, &thread_id, &issue_id, tables.as_deref(), &by).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|e| build_failure(index, item, e.to_string()))?;
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({
            "table": "thread_db", "action": "update", "threadId": scope.thread_id,
            "projectId": scope.project_id, "name": scope.home.path(),
            "dbTable": serde_json::Value::Null, "rowUri": serde_json::Value::Null,
        }),
    );
    if granting {
        Ok(format!("Granted {to} row writes on {table_names} of {uri}; every node of the issue may insert, update and delete their rows until you revoke or the issue resolves."))
    } else {
        Ok(format!("Revoked {to} row writes on {table_names} of {uri}"))
    }
}

// A thread has exactly one identifier: `name`. A payload still naming the
// retired `title` is refused by the contract gate, whose rejection enumerates
// the accepted keys and so points at `name` — no local check needed.

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (CairnResource::ThreadDb { project, home }, ChangeMode::Patch) => {
            let name = home.path();
            let uri = format!("{}/db", cairn_uri::build_thread_uri(project, home));
            let payload = item
                .payload
                .as_ref()
                .and_then(serde_json::Value::as_object)
                .ok_or_else(|| {
                    build_failure(index, item, "mode=patch requires an object payload")
                })?;
            let (scope, writer) = thread_write_scope(orch, request, project, home)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let operations = ["sql", "grant", "revoke"]
                .iter()
                .filter(|key| payload.contains_key(**key))
                .count();
            if operations != 1 {
                return Err(build_failure(
                    index,
                    item,
                    "payload takes exactly one of sql, grant and revoke",
                ));
            }
            if payload.contains_key("grant") || payload.contains_key("revoke") {
                if !matches!(writer, Writer::Owner) {
                    return Err(build_failure(
                        index,
                        item,
                        format!("only {name} grants on its db"),
                    ));
                }
                return mutate_db_grant(orch, request, index, item, &scope, payload, dry_run)
                    .await
                    .map(Some);
            }
            if let Writer::Grantee(grant) = &writer {
                let table = &grant.tables[0];
                return Err(build_failure(index, item, format!(
                    "A grant covers row writes on named tables, and SQL can't be scoped to a table. Write rows instead: append to {uri}/{table}, or patch or delete {uri}/{table}/<pk>."
                )));
            }
            let sql = payload
                .get("sql")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| build_failure(index, item, "payload.sql must be a string"))?;
            let statements =
                split_write_sql(sql).map_err(|error| build_failure(index, item, error))?;
            let params = statement_params(payload.get("params"), statements.len())
                .map_err(|error| build_failure(index, item, error))?;
            let statements: Vec<WriteStatement> = statements
                .into_iter()
                .zip(params)
                .map(|(sql, params)| WriteStatement {
                    sql,
                    params,
                    row: None,
                })
                .collect();
            police(&statements).map_err(|error| build_failure(index, item, error))?;
            if dry_run {
                format!("Would apply {} statements to {uri}", statements.len())
            } else {
                let statement_count = statements.len();
                let outcome = apply_write(
                    &scope,
                    statements,
                    orch.services.emitter.as_ref(),
                    &orch.db.local,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                format!(
                    "Applied {statement_count} statements to {uri} ({} rows changed)",
                    outcome.changed
                )
            }
        }
        (
            CairnResource::ThreadDbTable {
                project,
                home,
                table,
            },
            ChangeMode::Append,
        ) => {
            refuse_target_query(item, "An append")
                .map_err(|error| build_failure(index, item, error))?;
            let payload = row_payload(item).map_err(|error| build_failure(index, item, error))?;
            let (scope, writer) = thread_write_scope(orch, request, project, home)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            writer
                .require_table(&scope, table)
                .map_err(|error| build_failure(index, item, error))?;
            let shape = write_target_shape(&scope, table)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let append = db_rows::parse_append(&shape, payload)
                .map_err(|error| build_failure(index, item, error))?;
            let key = if shape.primary_key().is_some() {
                RowKey::Returned
            } else {
                RowKey::Unaddressed
            };
            // An upsert may only update, so it is left to the store's cap.
            let room = if headlines::is_headlines(table) && !append.upsert {
                headlines::make_room(&orch.db.local, &scope, append.rows.len())
                    .await
                    .map_err(|error| build_failure(index, item, error))?
            } else {
                headlines::Room::default()
            };
            let retiring = room.statements.len();
            let mut adjustments = append.adjustments.clone();
            adjustments.extend(room.adjustments);
            // A bulk append is one `apply_write`, so its rows commit or roll
            // back together, with any retirement that made room for them.
            let inserts = db_rows::append_sql(&shape, &append)
                .map_err(|error| build_failure(index, item, error))?;
            let count = inserts.len();
            let statements: Vec<WriteStatement> = room
                .statements
                .into_iter()
                .chain(
                    inserts
                        .into_iter()
                        .enumerate()
                        .map(|(position, (sql, params))| WriteStatement {
                            sql,
                            params,
                            row: Some(RowTarget {
                                table: shape.table.clone(),
                                action: if append.upsert {
                                    RowAction::Upsert
                                } else {
                                    RowAction::Insert
                                },
                                key: key.clone(),
                                position: append.bulk.then_some(position),
                            }),
                        }),
                )
                .collect();
            police(&statements).map_err(|error| build_failure(index, item, error))?;
            let collection = cairn_uri::build_db_table_uri(&scope.db_root(), table);
            let (verb, would) = if append.upsert {
                ("Upserted", "upsert")
            } else {
                ("Inserted", "insert")
            };
            if dry_run {
                cairn_common::adjustment::with_summary(
                    format!("Would {would} {count} row(s) into {collection}"),
                    &adjustments,
                )
            } else {
                let outcome = apply_write(
                    &scope,
                    statements,
                    orch.services.emitter.as_ref(),
                    &orch.db.local,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let rows: Vec<Option<String>> = outcome.rows.into_iter().skip(retiring).collect();
                let unaddressed = format!(
                    "`{table}` has a composite (or no) primary key, so its rows have no URI"
                );
                let summary = if append.bulk {
                    *applied_data = Some(serde_json::json!({
                        "uris": rows,
                        "count": count,
                    }));
                    match key {
                        RowKey::Unaddressed => {
                            format!("{verb} {count} rows into {collection}; {unaddressed}")
                        }
                        _ => format!(
                            "{verb} {count} rows into {collection}; the change's data.uris names each row, in order"
                        ),
                    }
                } else {
                    match rows.into_iter().flatten().next() {
                        Some(row) => {
                            let summary = format!("{verb} {row}");
                            *applied_data = Some(serde_json::json!({ "uri": row }));
                            summary
                        }
                        None => format!("{verb} one row into {collection}; {unaddressed}"),
                    }
                };
                writer.summary(
                    &scope,
                    cairn_common::adjustment::with_summary(summary, &adjustments),
                )
            }
        }
        (
            CairnResource::ThreadDbTable {
                project,
                home,
                table,
            },
            mode @ (ChangeMode::Patch | ChangeMode::Delete),
        ) => {
            let mode_name = if mode == ChangeMode::Patch {
                "patch"
            } else {
                "delete"
            };
            let params = target_query(item).map_err(|error| build_failure(index, item, error))?;
            let payload = row_payload(item).map_err(|error| build_failure(index, item, error))?;
            // A parent's acknowledgement of its child's headlines writes no row
            // of the child's store, so it is not the owner's row write below.
            if mode == ChangeMode::Patch
                && headlines::is_headlines(table)
                && payload.contains_key("seen")
            {
                refuse_target_query(item, "An acknowledgement")
                    .map_err(|error| build_failure(index, item, error))?;
                return headlines::parent_seen(orch, request, project, home, &payload, dry_run)
                    .await
                    .map(Some)
                    .map_err(|error| build_failure(index, item, error));
            }
            let (scope, writer) = thread_write_scope(orch, request, project, home)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let collection = cairn_uri::build_db_table_uri(&scope.db_root(), table);
            if !params.iter().any(|param| param.key == "where") {
                return Err(build_failure(
                    index,
                    item,
                    db_rows::collection_write_needs_where(&collection, mode_name),
                ));
            }
            if mode == ChangeMode::Patch && payload.is_empty() {
                return Err(build_failure(
                    index,
                    item,
                    "patch needs the columns to change: payload:{column: value, ...}",
                ));
            }
            if mode == ChangeMode::Delete && !payload.is_empty() {
                return Err(build_failure(index, item, "delete takes no payload"));
            }
            writer
                .require_table(&scope, table)
                .map_err(|error| build_failure(index, item, error))?;
            let shape = write_target_shape(&scope, table)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let filters = db_rows::parse_write_filters(&params, &shape, &collection, mode_name)
                .map_err(|error| build_failure(index, item, error))?;
            if mode == ChangeMode::Patch && db_rows::is_text_edit(&shape, &payload) {
                return Err(build_failure(
                    index,
                    item,
                    format!(
                        "old_string/new_string edits one row's text in place; patch that row's URI ({collection}/<pk>), or send whole column values to patch every row where= matches"
                    ),
                ));
            }
            let mut adjustments = Vec::new();
            let (sql, params, action) = if mode == ChangeMode::Patch {
                let columns = db_rows::payload_columns(
                    &shape,
                    &payload,
                    PayloadUse::Update,
                    "payload",
                    &mut adjustments,
                )
                .map_err(|error| build_failure(index, item, error))?;
                let (sql, params) = db_rows::update_where_sql(&shape, &filters, &columns);
                (sql, params, RowAction::Update)
            } else {
                let (sql, params) = db_rows::delete_where_sql(&shape, &filters);
                (sql, params, RowAction::Delete)
            };
            let statement = WriteStatement {
                sql,
                params,
                row: Some(RowTarget {
                    table: shape.table.clone(),
                    action,
                    key: RowKey::Matched,
                    position: None,
                }),
            };
            police(std::slice::from_ref(&statement))
                .map_err(|error| build_failure(index, item, error))?;
            let scoped = format!(
                "{collection}{}",
                cairn_core::internal::resource_support::sql_rows::describe_filters(&filters)
            );
            let verb = if action == RowAction::Update {
                "Updated"
            } else {
                "Deleted"
            };
            if dry_run {
                format!(
                    "Would have {} the rows of {scoped}",
                    verb.to_ascii_lowercase()
                )
            } else {
                let outcome = apply_write(
                    &scope,
                    vec![statement],
                    orch.services.emitter.as_ref(),
                    &orch.db.local,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                *applied_data = Some(serde_json::json!({ "count": outcome.changed }));
                cairn_common::adjustment::with_summary(
                    writer.summary(
                        &scope,
                        format!("{verb} {} row(s) of {scoped}", outcome.changed),
                    ),
                    &adjustments,
                )
            }
        }
        (
            CairnResource::ThreadDbRow {
                project,
                home,
                table,
                pk,
            },
            mode @ (ChangeMode::Patch | ChangeMode::Delete),
        ) => {
            refuse_target_query(item, "A row URI")
                .map_err(|error| build_failure(index, item, error))?;
            let mut payload =
                row_payload(item).map_err(|error| build_failure(index, item, error))?;
            if mode == ChangeMode::Patch && payload.is_empty() {
                return Err(build_failure(
                    index,
                    item,
                    "patch needs the columns to change: payload:{column: value, ...}",
                ));
            }
            if mode == ChangeMode::Delete && !payload.is_empty() {
                return Err(build_failure(index, item, "delete takes no payload"));
            }
            let headline_patch = mode == ChangeMode::Patch && headlines::is_headlines(table);
            let retired = if headline_patch {
                headlines::take_retire(&mut payload)
                    .map_err(|error| build_failure(index, item, error))?
            } else {
                None
            };
            let (scope, writer) = thread_write_scope(orch, request, project, home)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let root = scope.db_root();
            let row_uri = cairn_uri::build_db_row_uri(&root, table, pk);
            writer
                .require_table(&scope, table)
                .map_err(|error| build_failure(index, item, error))?;
            let shape = write_target_shape(&scope, table)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let key = shape.primary_key().ok_or_else(|| {
                build_failure(index, item, db_rows::rows_have_no_uri(&root, table))
            })?;
            let mut adjustments = Vec::new();
            let mut replaced = None;
            let mut live_note = None;
            let (sql, params, action) = if mode == ChangeMode::Patch {
                let db = cairn_core::threads::db_store::open(&scope.thread_id)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                let resolved = db_rows::resolve_row_patch(
                    &db,
                    &shape,
                    key,
                    pk,
                    &row_uri,
                    payload,
                    &mut adjustments,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                replaced = resolved.replaced;
                let columns = db_rows::payload_columns(
                    &shape,
                    &resolved.columns,
                    PayloadUse::Update,
                    "payload",
                    &mut adjustments,
                )
                .map_err(|error| build_failure(index, item, error))?;
                if headline_patch && retired.is_none() {
                    live_note =
                        headlines::still_live(&scope.thread_id, &row_uri, pk, &columns).await;
                }
                let (sql, params) = db_rows::update_sql(&shape, key, pk, &columns);
                (sql, params, RowAction::Update)
            } else {
                let (sql, params) = db_rows::delete_sql(&shape, key, pk);
                (sql, params, RowAction::Delete)
            };
            let statement = WriteStatement {
                sql,
                params,
                row: Some(RowTarget {
                    table: shape.table.clone(),
                    action,
                    key: RowKey::Known(pk.clone()),
                    position: None,
                }),
            };
            police(std::slice::from_ref(&statement))
                .map_err(|error| build_failure(index, item, error))?;
            let verb = if action == RowAction::Update {
                "Updated"
            } else {
                "Deleted"
            };
            let replaced = replaced.map(|line| format!(". {line}")).unwrap_or_default();
            let note = retired
                .as_deref()
                .map(headlines::retired_line)
                .or(live_note)
                .map(|note| format!("\n{note}"))
                .unwrap_or_default();
            if dry_run {
                format!(
                    "Would have {} {row_uri}{replaced}",
                    verb.to_ascii_lowercase()
                )
            } else {
                apply_write(
                    &scope,
                    vec![statement],
                    orch.services.emitter.as_ref(),
                    &orch.db.local,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let summary = format!("{verb} {row_uri}{replaced}{note}");
                *applied_data = Some(serde_json::json!({ "uri": row_uri }));
                writer.summary(
                    &scope,
                    cairn_common::adjustment::with_summary(summary, &adjustments),
                )
            }
        }
        (CairnResource::ThreadChildren { project, home }, ChangeMode::Append) => {
            return create_child_thread(
                orch,
                request,
                index,
                item,
                dry_run,
                project,
                home,
                applied_data,
            )
            .await
            .map(Some);
        }
        // An agent asking for a top-level thread files a request; the thread
        // exists only once the operator accepts it (tenet 1527). The operator
        // creates threads directly through the app.
        (CairnResource::ProjectThreads { project }, ChangeMode::Append) => {
            let payload = append_payload(index, item)?;
            let name = payload_non_empty_str(payload, "name", &[])
                .ok_or_else(|| build_failure(index, item, "payload.name is required"))?;
            validate_thread_name(name).map_err(|e| build_failure(index, item, e))?;
            let charter = payload
                .get("jurisdiction")
                .and_then(|v| v.as_str())
                .filter(|charter| !charter.trim().is_empty())
                .ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        "payload.jurisdiction is required: the thread's charter, which the operator reads before accepting",
                    )
                })?;
            let content = payload
                .get("content")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let model = payload
                .get("model")
                .map(thread_model_selection)
                .transpose()
                .map_err(|e| build_failure(index, item, e))?;
            return file_thread_request(
                orch,
                request,
                index,
                item,
                dry_run,
                cairn_core::operator_requests::create_thread::ThreadAsk {
                    project_key: project.to_string(),
                    parent: None,
                    parent_id: None,
                    name: name.to_string(),
                    charter: charter.to_string(),
                    definition: None,
                    model,
                    opening: content,
                },
                &[],
                applied_data,
            )
            .await
            .map(Some);
        }
        // The thread itself, top-level or a child. Dispatch delegated the
        // address first, so a child arrives as its own home.
        (_, mode @ (ChangeMode::Patch | ChangeMode::Delete)) => {
            let Some((project, home)) = cairn_uri::thread_root(resource) else {
                return Ok(None);
            };
            let (project, home) = (&project, &home);
            let name = home.path();
            let name = name.as_str();
            let (db, project_id) = project_id(orch, project)
                .await
                .map_err(|e| build_failure(index, item, e))?;
            let thread = thread_by_home(&db, &project_id, home)
                .await
                .map_err(|e| build_failure(index, item, e))?;
            match mode {
                ChangeMode::Delete => {
                    if dry_run {
                        format!("Would delete thread {project}/{name}")
                    } else {
                        let (released, forwards) = cairn_core::threads::crud::delete(
                            &db,
                            orch.services.emitter.as_ref(),
                            &orch.process_state,
                            &thread.id,
                            &orch.anon_device_manager.device_id(),
                        )
                        .await
                        .map_err(|e| build_failure(index, item, e.to_string()))?;
                        forwards.deliver(orch, &db).await;
                        if released {
                            if let Err(error) = cairn_core::execution::queue::settle(orch).await {
                                log::warn!(
                                    "Queue settlement after thread deletion failed: {error}"
                                );
                            }
                        }
                        let _ = orch.services.emitter.emit(
                            "db-change",
                            cairn_core::internal::notify::thread_db_change(&thread, "delete"),
                        );
                        format!("Deleted thread {project}/{name}")
                    }
                }
                ChangeMode::Patch => {
                    let payload = item
                        .payload
                        .as_ref()
                        .and_then(|v| v.as_object())
                        .ok_or_else(|| {
                            build_failure(index, item, "mode=patch requires an object payload")
                        })?;
                    if payload.contains_key("parent") {
                        return move_thread(
                            orch, request, index, item, dry_run, project, &db, &thread, payload,
                        )
                        .await
                        .map(Some);
                    }
                    if let Some(action) = payload.get("action") {
                        let action = action.as_str().ok_or_else(|| {
                            build_failure(index, item, "payload.action must be the string 'stop'")
                        })?;
                        if action != "stop" {
                            return Err(build_failure(
                                index,
                                item,
                                "payload.action must be 'stop'",
                            ));
                        }
                        if payload.len() != 1 {
                            return Err(build_failure(
                                index,
                                item,
                                "payload.action cannot be combined with thread metadata",
                            ));
                        }
                        let job_id = db
                            .read(|conn| {
                                let project = project.to_string();
                                let home = home.clone();
                                Box::pin(async move {
                                    cairn_core::threads::session_job_id_by_home_conn(
                                        conn, &project, &home,
                                    )
                                    .await
                                })
                            })
                            .await
                            .map_err(|error| build_failure(index, item, error.to_string()))?
                            .ok_or_else(|| {
                                build_failure(
                                    index,
                                    item,
                                    format!("thread {project}/{name} has no session job"),
                                )
                            })?;
                        return match cairn_core::internal::orchestrator::lifecycle::live_run_id_for_job(
                            orch, &job_id,
                        ) {
                            Some(run_id) if dry_run => Ok(Some(format!(
                                "Would stop {name}: interrupt run {run_id}'s active turn and park the session warm (resumable)"
                            ))),
                            Some(run_id) => {
                                cairn_core::internal::orchestrator::lifecycle::stop_session(orch, &run_id)
                                    .map_err(|error| build_failure(index, item, error))?;
                                Ok(Some(format!(
                                    "Stopped {name}: interrupted run {run_id}'s active turn and parked the session warm (resumable; cascades to child runs)"
                                )))
                            }
                            None => {
                                let job = cairn_core::jobs::queries::get_job(&db, &job_id)
                                    .await
                                    .map_err(|error| build_failure(index, item, error.to_string()))?;
                                if job.status.is_terminal() {
                                    Ok(Some(format!(
                                        "thread {name} has no active run to stop"
                                    )))
                                } else if dry_run {
                                    Ok(Some(format!(
                                        "Would stop {name}: cancel its pending prompt, drop the pending successor, stop child runs, and idle the job (no live run attached)"
                                    )))
                                } else {
                                    cairn_core::internal::orchestrator::lifecycle::stop_job(orch, &job_id)
                                        .map_err(|error| build_failure(index, item, error))?;
                                    let status = cairn_core::jobs::queries::get_job(&db, &job_id)
                                        .await
                                        .map_err(|error| {
                                            build_failure(index, item, error.to_string())
                                        })?
                                        .status;
                                    Ok(Some(format!(
                                        "Stopped {name}: cancelled pending input, stopped child runs, and the job is now {status} (steerable for a follow-up)"
                                    )))
                                }
                            }
                        };
                    }
                    // The placement default is the thread's, keyed by its id, so
                    // it rides beside any metadata change and a rename leaves it
                    // where it was.
                    // Validated (and a name resolved) before anything is
                    // written, like every other key here: a refused patch
                    // applies none of its keys.
                    let placement_default = match payload.get("executor") {
                        Some(value) => Some(
                            cairn_core::internal::fleet::placement_default::prepare_patch(
                                orch, request, value,
                            )
                            .await
                            .map_err(|e| build_failure(index, item, e))?,
                        ),
                        None => None,
                    };
                    let placement_owner =
                        cairn_core::internal::fleet::placement_default::DefaultOwner::Thread(
                            thread.id.clone(),
                        );
                    if payload.len() == 1 {
                        if let Some(prepared) = placement_default {
                            return cairn_core::internal::fleet::placement_default::commit_patch(
                                &db,
                                &placement_owner,
                                prepared,
                                dry_run,
                            )
                            .await
                            .map(Some)
                            .map_err(|e| build_failure(index, item, e));
                        }
                    }
                    if let Some(new_name) = payload.get("name").and_then(|v| v.as_str()) {
                        if home.is_child() {
                            cairn_uri::thread_name::validate_child_thread_name(new_name)
                        } else {
                            validate_thread_name(new_name)
                        }
                        .map_err(|e| build_failure(index, item, e))?;
                    }
                    let status = payload
                        .get("status")
                        .and_then(|v| v.as_str())
                        .map(cairn_db::models::ThreadStatus::parse)
                        .transpose()
                        .map_err(|e| build_failure(index, item, e))?;
                    if let Some(definition) = payload.get("definition").and_then(|v| v.as_str()) {
                        cairn_core::threads::resolve_thread_definition(Some(definition))
                            .map_err(|e| build_failure(index, item, e))?;
                    }
                    let model = payload
                        .get("model")
                        .map(thread_model_selection)
                        .transpose()
                        .map_err(|e| build_failure(index, item, e))?;
                    let model = match model {
                        Some(model) => Some(
                            cairn_core::threads::crud::resolve_thread_model(
                                orch,
                                &db,
                                &thread.id,
                                Some(&model.backend),
                                model.model.as_str(),
                            )
                            .await
                            .map_err(|e| build_failure(index, item, e.to_string()))?,
                        ),
                        None => None,
                    };
                    let patched = if dry_run {
                        format!("Would patch thread {project}/{name}")
                    } else {
                        // One update operation, the same one the desktop command
                        // builds. The resource boundary validates and resolves
                        // names; persistence — metadata, definition, status, and
                        // the session establishment they imply — belongs to
                        // `crud::update` alone, so an agent-side patch and a
                        // desktop edit cannot reach different end states.
                        let outcome = cairn_core::threads::crud::update_with_lifecycle(
                            orch,
                            &db,
                            cairn_db::models::UpdateThread {
                                id: thread.id.clone(),
                                name: payload
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .map(str::to_string),
                                jurisdiction: payload
                                    .get("jurisdiction")
                                    .and_then(|v| v.as_str())
                                    .map(|value| Some(value.to_string())),
                                definition: payload
                                    .get("definition")
                                    .and_then(|v| v.as_str())
                                    .map(|value| Some(value.to_string())),
                                status,
                                model,
                            },
                            if request.is_desktop_operator() {
                                cairn_core::threads::crud::ThreadEditor::Operator
                            } else {
                                cairn_core::threads::crud::ThreadEditor::Agent
                            },
                        )
                        .await
                        .map_err(|e| build_failure(index, item, e.to_string()))?;
                        for change in outcome.db_changes() {
                            let _ = orch.services.emitter.emit("db-change", change);
                        }
                        let closed = if outcome.closed_children.is_empty() {
                            String::new()
                        } else {
                            format!(
                                "; closed its {} child thread(s) with it: {}",
                                outcome.closed_children.len(),
                                outcome
                                    .closed_children
                                    .iter()
                                    .map(|(_, child)| child.name.as_str())
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            )
                        };
                        let took = outcome
                            .took_former_address
                            .as_ref()
                            .map(|taken| format!(". {}", taken.notice()))
                            .unwrap_or_default();
                        format!(
                            "Patched thread {}{closed}{took}",
                            cairn_uri::build_thread_uri(
                                project,
                                &cairn_core::threads::crud::home_of(&outcome.thread)
                            )
                        )
                    };
                    match placement_default {
                        Some(prepared) => {
                            let line =
                                cairn_core::internal::fleet::placement_default::commit_patch(
                                    &db,
                                    &placement_owner,
                                    prepared,
                                    dry_run,
                                )
                                .await
                                .map_err(|e| build_failure(index, item, e))?;
                            format!("{patched}. {line}")
                        }
                        None => patched,
                    }
                }
                _ => unreachable!(),
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

/// Move a thread in the tree (tenet 1510): a patch of `{parent, name?}` on the
/// thread's root, `parent` a top-level thread's URI to move under or `null` to
/// make it top-level. The verified desktop operator moves any thread; a
/// thread's session or its tasks move only its own child, to the top level
/// or under another top-level thread. The move itself, its validation and
/// that authority against the live tree are one transaction in
/// [`cairn_core::threads::moves::move_thread`].
#[allow(clippy::too_many_arguments)]
async fn move_thread(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    db: &cairn_db::storage::LocalDb,
    thread: &cairn_db::models::Thread,
    payload: &serde_json::Map<String, serde_json::Value>,
) -> ResourceMutationResult<String> {
    use cairn_core::threads::moves::{MoveActor, MoveThread};
    if let Some(key) = payload
        .keys()
        .find(|key| !matches!(key.as_str(), "parent" | "name"))
    {
        return Err(build_failure(
            index,
            item,
            format!(
                "a move takes parent and name only; patch {key} in its own item. Nothing changed."
            ),
        ));
    }
    let parent = match payload.get("parent") {
        Some(serde_json::Value::Null) | None => None,
        Some(serde_json::Value::String(uri)) => {
            let found = db
                .read(|conn| {
                    let uri = uri.clone();
                    Box::pin(async move {
                        cairn_core::threads::resolve_parent_thread_uri_conn(conn, &uri).await
                    })
                })
                .await
                .map_err(|error| build_failure(index, item, error.to_string()))?;
            match found {
                Some((id, _, _)) => Some(id),
                None => {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "parent takes the URI of a top-level thread in {project} to move under, or null to make the thread top-level; {uri} names no thread here"
                        ),
                    ))
                }
            }
        }
        Some(_) => {
            return Err(build_failure(
                index,
                item,
                "parent is a top-level thread's URI, or null to make the thread top-level",
            ))
        }
    };
    let name = match payload.get("name") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(name)) => Some(name.clone()),
        Some(_) => {
            return Err(build_failure(
                index,
                item,
                "name is the thread's new leaf name",
            ))
        }
    };
    let actor = if request.is_desktop_operator() {
        MoveActor::Operator
    } else {
        match acting_thread(orch, request, project).await {
            Some((acting, _)) => MoveActor::Thread(acting),
            None => {
                return Err(build_failure(
                    index,
                    item,
                    "a thread is moved by the operator, or by its parent for its own child; this write acts for no thread. Ask the operator or the thread's parent.",
                ))
            }
        }
    };
    let input = MoveThread {
        id: thread.id.clone(),
        parent,
        name,
        actor,
    };
    if dry_run {
        return cairn_core::threads::moves::preview_move(orch, db, input)
            .await
            .map_err(|error| build_failure(index, item, error.to_string()));
    }
    let moved = cairn_core::threads::moves::move_thread(orch, db, input)
        .await
        .map_err(|error| build_failure(index, item, error.to_string()))?;
    for change in moved.db_changes() {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(moved.summary())
}

/// Ask the operator for a child thread beneath the top-level thread at
/// `home` (tenets 1510, 1527): an append of `{name, jurisdiction,
/// definition?, model?}` to `cairn://p/P/{parent}/threads` files a
/// `create_thread` request, and the child exists only once the operator
/// accepts it. The child is then a thread like any other (its own session,
/// record, database and facilities, through the same birth), with a charter
/// its parent writes inside its own.
///
/// Only a write positively resolved to the parent may ask (its session, a
/// task it spawned, or a service call it delegated); every other writer,
/// including one acting for no thread, is refused, so the operator asks the
/// parent. A child cannot have children, so a child home has no `threads` collection
/// at all (the address refuses it).
#[allow(clippy::too_many_arguments)]
async fn create_child_thread(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    home: &cairn_uri::ThreadHome,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<String> {
    let mut payload = append_payload(index, item)?.clone();
    let Some(keys) = payload.as_object_mut() else {
        return Err(build_failure(
            index,
            item,
            "the payload is an object: {name, jurisdiction, definition?, model?}",
        ));
    };
    // A thread's charter is its jurisdiction (tenet 1464): the one meaning
    // `charter` can have here.
    let mut adjustments = Vec::new();
    if let Some(charter) = keys.remove("charter") {
        if keys.contains_key("jurisdiction") {
            return Err(build_failure(
                index,
                item,
                "the payload has both charter and jurisdiction, which are the same field; send the child's charter once, as jurisdiction",
            ));
        }
        keys.insert("jurisdiction".to_string(), charter);
        adjustments.push(cairn_common::adjustment::Adjustment::new(
            "payload",
            "charter",
            "jurisdiction",
            "a thread's charter is its jurisdiction key",
        ));
    }
    if let Some(key) = keys.keys().find(|key| {
        !matches!(
            key.as_str(),
            "name" | "jurisdiction" | "definition" | "model"
        )
    }) {
        return Err(build_failure(
            index,
            item,
            format!("a child thread takes name, jurisdiction, definition and model, not {key}"),
        ));
    }
    let payload = &payload;
    let name = payload_non_empty_str(payload, "name", &[])
        .ok_or_else(|| build_failure(index, item, "payload.name is required"))?;
    cairn_uri::thread_name::validate_child_thread_name(name)
        .map_err(|e| build_failure(index, item, e))?;
    // The charter exactly as sent: the operator reads every byte of it.
    let jurisdiction = payload
        .get("jurisdiction")
        .and_then(|v| v.as_str())
        .filter(|charter| !charter.trim().is_empty())
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                "payload.jurisdiction is required: the child's charter, which works inside the parent's",
            )
        })?;
    let definition = payload
        .get("definition")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    if let Some(definition) = definition.as_deref() {
        cairn_core::threads::resolve_thread_definition(Some(definition))
            .map_err(|e| build_failure(index, item, e))?;
    }
    let model = payload
        .get("model")
        .map(thread_model_selection)
        .transpose()
        .map_err(|e| build_failure(index, item, e))?;
    let (db, project_id) = project_id(orch, project)
        .await
        .map_err(|e| build_failure(index, item, e))?;
    let parent = thread_by_home(&db, &project_id, home)
        .await
        .map_err(|e| build_failure(index, item, e))?;
    // Only the parent thread itself (its session, a task it spawned, or a
    // service call delegated by it) creates its children, and only on positive
    // proof: a write that resolves to no acting thread is refused, because a
    // resource write cannot prove it comes from the operator (see `grants.rs`)
    // and an issue agent or a standing service run resolves to none either.
    let parent_uri = cairn_uri::build_thread_uri(project, home);
    match acting_thread(orch, request, project).await {
        Some((acting, _)) if acting == parent.id => {}
        acting => {
            let acts_for = match acting {
                Some((_, name)) => format!("this write acts for {name}"),
                None => "this write acts for no thread".to_string(),
            };
            return Err(build_failure(
                index,
                item,
                format!(
                    "only {parent_uri} itself creates its child threads, from its own session or a task it spawned; {acts_for}. Message the parent to ask for one."
                ),
            ));
        }
    }
    file_thread_request(
        orch,
        request,
        index,
        item,
        dry_run,
        cairn_core::operator_requests::create_thread::ThreadAsk {
            project_key: project.to_string(),
            parent: Some(cairn_uri::ThreadHome::top(parent.name.clone())),
            // The thread just authorized as the asker, by id: never whichever
            // thread holds that name by the time the ask is frozen.
            parent_id: Some(parent.id.clone()),
            name: name.to_string(),
            charter: jurisdiction.to_string(),
            definition,
            model,
            opening: None,
        },
        &adjustments,
        applied_data,
    )
    .await
}

/// File the request a thread collection append makes (tenet 1527): freeze
/// the ask, file it without waiting, and answer in the one sentence the role
/// prompt and docs use, with the request URI as data. Nothing about the
/// thread exists until the operator accepts; a preview reads but writes
/// nothing.
#[allow(clippy::too_many_arguments)]
async fn file_thread_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    ask: cairn_core::operator_requests::create_thread::ThreadAsk,
    adjustments: &[cairn_common::adjustment::Adjustment],
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<String> {
    use cairn_core::operator_requests::create_thread;
    if dry_run {
        let home = match &ask.parent {
            Some(parent) => cairn_uri::ThreadHome::nested(parent.path(), ask.name.clone()),
            None => cairn_uri::ThreadHome::top(ask.name.clone()),
        };
        return Ok(cairn_common::adjustment::with_summary(
            format!(
                "Would file a request asking the operator to create the thread {}; nothing would be created",
                cairn_uri::build_thread_uri(&ask.project_key, &home)
            ),
            adjustments,
        ));
    }
    let act = create_thread::freeze(orch, request, ask)
        .await
        .map_err(|e| build_failure(index, item, e))?;
    let filed = create_thread::file(orch, request, act)
        .await
        .map_err(|e| build_failure(index, item, e))?;
    *applied_data = Some(serde_json::json!({
        "request": filed.request.uri,
        "kind": filed.request.kind.as_str(),
        "state": filed.request.state.as_str(),
        "filed": filed.created,
    }));
    Ok(cairn_common::adjustment::with_summary(
        create_thread::filed_reply(&filed.request.uri),
        adjustments,
    ))
}
