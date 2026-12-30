use cairn_common::protocol::{DispatchOrigin, RowWriteInstrument, RowWriteOrigin};
use cairn_uri::{canonical_project, parse_uri, CairnResource};
use serde_json::{json, Value};

use crate::row_writes::{self, GatedChange, InputError};
use crate::PageOperator;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

const MAX_READ_PATHS: usize = 16;

const NOUN: &str = "the database browser";

const APP_DB_READ_ONLY: &str =
    "cairn://db is the application database, read-only at every URI; the database browser writes rows of a thread's tables";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbBrowserError {
    BadRequest(String),
    Refused(String),
    Failed(String),
}

impl std::fmt::Display for DbBrowserError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadRequest(message) | Self::Refused(message) | Self::Failed(message) => {
                f.write_str(message)
            }
        }
    }
}

async fn project_id_of(orch: &Orchestrator, project: &str) -> Result<String, String> {
    let db = orch.db.for_project(project).await;
    cairn_core_base::run_context::project_id_by_key(&db, project).await
}

async fn require_project(
    orch: &Orchestrator,
    project_id: &str,
    project: &str,
    target: &str,
) -> Result<(), String> {
    match project_id_of(orch, project).await {
        Ok(id) if id == project_id => Ok(()),
        _ => Err(format!(
            "{target}: the database browser reads and writes thread databases in its own project, not in {project}"
        )),
    }
}

async fn gate_read(orch: &Orchestrator, project_id: &str, target: &str) -> Result<(), String> {
    if !target.starts_with("cairn://") {
        return Err(format!(
            "{target}: the database browser reads database URIs by canonical address (cairn://p/PROJECT/t/THREAD/db..., or cairn://db...)"
        ));
    }
    let identity = target.split(['?', '#']).next().unwrap_or_default();
    let resource =
        parse_uri(identity).and_then(|parsed| cairn_uri::delegate_thread_descendant(parsed).ok());
    match resource {
        Some(
            CairnResource::ThreadDb { project, .. }
            | CairnResource::ThreadDbSchema { project, .. }
            | CairnResource::ThreadDbTable { project, .. }
            | CairnResource::ThreadDbRow { project, .. },
        ) => require_project(orch, project_id, &project, target).await,
        Some(CairnResource::Db | CairnResource::DbTable { .. } | CairnResource::DbRow { .. }) => {
            Ok(())
        }
        _ => Err(format!(
            "{target}: the database browser reads only database URIs (a thread's .../db, .../db/schema, .../db/<table>[/<pk>], or cairn://db[/<table>[/<pk>]])"
        )),
    }
}

pub async fn read_db(
    orch: &Orchestrator,
    project_id: &str,
    paths: &[String],
    origin: DispatchOrigin,
) -> Result<Value, DbBrowserError> {
    if paths.is_empty() || paths.len() > MAX_READ_PATHS {
        return Err(DbBrowserError::BadRequest(format!(
            "read_db takes 1 to {MAX_READ_PATHS} database URIs"
        )));
    }
    let targets: Vec<String> = paths.iter().map(|path| path.trim().to_string()).collect();
    let mut refusals = Vec::new();
    for target in &targets {
        if let Err(refusal) = gate_read(orch, project_id, target).await {
            refusals.push(refusal);
        }
    }
    if !refusals.is_empty() {
        return Err(DbBrowserError::Refused(refusals.join("\n")));
    }
    let request = McpCallbackRequest {
        tool: "read_batch".to_string(),
        payload: json!({ "paths": targets, "include_bodies": true }),
        origin: Some(origin),
        ..Default::default()
    };
    let output = orch
        .callbacks()
        .dispatch_tool(orch, &request)
        .await
        .into_inner();
    Ok(json!({ "result": output.content, "reminders": [] }))
}

struct WriteThread {
    project: String,
    home: cairn_uri::ThreadHome,
}

fn gate_write(changes: &[Value]) -> Result<(Vec<GatedChange>, WriteThread), Vec<String>> {
    let mut gated = Vec::with_capacity(changes.len());
    let mut refusals = Vec::new();
    let mut thread: Option<WriteThread> = None;
    for change in changes {
        let change = match row_writes::read_change(change, NOUN) {
            Ok(change) => change,
            Err(refusal) => {
                refusals.push(refusal);
                continue;
            }
        };
        let target = change.target.as_str();
        if !target.starts_with("cairn://") {
            refusals.push(format!(
                "{target}: the database browser writes rows by canonical address, cairn://p/PROJECT/t/THREAD/db/<table>[/<pk>]"
            ));
            continue;
        }
        let identity = target.split(['?', '#']).next().unwrap_or_default();
        if matches!(
            parse_uri(identity),
            Some(CairnResource::Db | CairnResource::DbTable { .. } | CairnResource::DbRow { .. })
        ) {
            refusals.push(format!("{target}: {APP_DB_READ_ONLY}"));
            continue;
        }
        let row_target = match row_writes::row_target(target, target) {
            Ok(Some(row_target)) => row_target,
            Ok(None) => {
                refusals.push(format!(
                    "{target}: the database browser writes only rows of a thread's tables (append to .../db/<table>, patch or delete .../db/<table>/<pk> or .../db/<table>?where=...)"
                ));
                continue;
            }
            Err(refusal) => {
                refusals.push(refusal);
                continue;
            }
        };
        match &thread {
            None => {
                thread = Some(WriteThread {
                    project: row_target.project.clone(),
                    home: row_target.home.clone(),
                });
            }
            Some(first)
                if canonical_project(&first.project) != canonical_project(&row_target.project)
                    || first.home != row_target.home =>
            {
                refusals.push(format!(
                    "{target}: one browser write touches one thread's rows; this batch began in {}",
                    cairn_uri::build_thread_uri(&first.project, &first.home)
                ));
                continue;
            }
            Some(_) => {}
        }
        let Some(mutation) = row_target.mutation(&change.mode) else {
            refusals.push(format!(
                "{target}: mode `{}` is refused; the database browser appends to .../db/<table>, and patches or deletes .../db/<table>/<pk> or .../db/<table>?where=...",
                change.mode
            ));
            continue;
        };
        gated.push(GatedChange::new(
            &change,
            target.to_string(),
            &row_target,
            mutation,
        ));
    }
    match thread {
        Some(thread) if refusals.is_empty() => Ok((gated, thread)),
        _ => Err(refusals),
    }
}

pub async fn write_db_rows(
    orch: &Orchestrator,
    project_id: &str,
    input: &Value,
    operator: &PageOperator,
) -> Result<Value, DbBrowserError> {
    let (changes, atomic) =
        row_writes::split_input(input, "write_db_rows", NOUN).map_err(|error| match error {
            InputError::BadRequest(message) => DbBrowserError::BadRequest(message),
            InputError::Refused(message) => DbBrowserError::Refused(message),
        })?;
    let (gated, thread) =
        gate_write(&changes).map_err(|refusals| DbBrowserError::Refused(refusals.join("\n")))?;
    let first = gated
        .first()
        .and_then(GatedChange::target)
        .unwrap_or_default()
        .to_string();
    require_project(orch, project_id, &thread.project, &first)
        .await
        .map_err(DbBrowserError::Refused)?;
    let db = orch.db.for_project(&thread.project).await;
    let owner_thread_id =
        cairn_core_base::threads::address::thread_id_in_project(&db, project_id, &thread.home)
            .await
            .map_err(|error| DbBrowserError::Failed(error.to_string()))?
            .ok_or_else(|| {
                DbBrowserError::Refused(format!(
                    "{first}: no thread `{}` in {}",
                    thread.home.path(),
                    thread.project
                ))
            })?;

    let origin = RowWriteOrigin {
        instrument: RowWriteInstrument::DbBrowser,
        owner_thread_id,
        owner: cairn_uri::build_thread_uri(&thread.project, &thread.home),
        project_id: project_id.to_string(),
        actor: operator.actor.clone(),
        appearance: operator.appearance.clone(),
    };
    let raw = row_writes::dispatch(orch, &origin, &gated, atomic).await;
    let report: Value = serde_json::from_str(&raw)
        .map_err(|_| DbBrowserError::Failed(format!("the write did not complete: {raw}")))?;
    if row_writes::is_blocking(&report) {
        return Err(DbBrowserError::Refused(
            "a write through the database browser cannot wait on an answer".to_string(),
        ));
    }
    row_writes::journal(orch, &origin, &report, &gated).await;
    Ok(json!({ "result": raw, "reminders": [] }))
}
