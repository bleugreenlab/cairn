//! Check requests through their resources: `append` on a node's or task's
//! `checks` files one request per suite, and `patch {action:"cancel"}` on
//! `check-requests/<id>` withdraws one
//! ([`cairn_core::internal::execution::checks::requests`]).
//!
//! The requester is always the authenticated writer, never the payload: the
//! operator, or the run's own node. The node the address names is whose head
//! the request judges when it names no revision.
//!
//! A cancel of a live request is the requester's, a node sharing the
//! requester's branch, the operator's, or that of the thread the requester's
//! issue is parented to as the edge stands now (its session, or a task it
//! spawned): that thread could close the whole issue, which cancels every
//! request its nodes filed, so one cancel gives it no further reach. Anyone
//! else is refused, naming who can. A cancel of a request that already
//! finished changes nothing, so any caller is told how it ended.

use super::super::{build_failure, payload_non_empty_str};
use super::Writer;
use cairn_common::executor_protocol::{CheckSelectorSource, ExecutorSelector};
use cairn_core::internal::execution::check_placement::CheckPlacementOverride;
use cairn_core::internal::execution::checks::requests::{self, CheckRequestSpec};
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::internal::storage::LocalDb;
use cairn_uri::CairnResource;
use serde::Deserialize;

/// How long a filing waits for a request the ledger already answers, so a
/// cached verdict is in the reply rather than one read away.
const SETTLE_IN_REPLY: std::time::Duration = std::time::Duration::from_millis(1500);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FilePayload {
    #[serde(default)]
    suite: Option<String>,
    #[serde(default)]
    suites: Option<Vec<String>>,
    #[serde(default)]
    revision: Option<String>,
    #[serde(default)]
    retry: bool,
    /// Narrow where the lane runs: a machine name or a platform, nothing else.
    #[serde(default)]
    executor: Option<ExecutorSelector>,
    /// Who chose `executor`. Explicit when omitted.
    #[serde(default)]
    selector_source: Option<CheckSelectorSource>,
    /// `full` runs the whole suite on a branch revision too; the default runs
    /// the change's related selection there (tenet 1498).
    #[serde(default)]
    selection: requests::RequestedSelection,
}

impl FilePayload {
    fn suites(&self) -> Result<Vec<String>, String> {
        let mut suites: Vec<String> = self
            .suite
            .iter()
            .chain(self.suites.iter().flatten())
            .map(|suite| suite.trim().to_string())
            .collect();
        if suites.iter().any(String::is_empty) || suites.is_empty() {
            return Err(
                "name at least one configured suite: payload.suite, or payload.suites for several, e.g. payload:{suite:\"rust-tests\"}. Filing every suite at once would place one lane per suite on the fleet, so a request names the ones it wants; the project's suites are listed by reading cairn:~/checks. Nothing was filed."
                    .into(),
            );
        }
        let mut seen = std::collections::HashSet::new();
        suites.retain(|suite| seen.insert(suite.clone()));
        Ok(suites)
    }

    /// The validated override this request carries, refused before anything
    /// is filed when it asks for more than a name or a platform.
    fn placement(&self) -> Result<Option<CheckPlacementOverride>, String> {
        match (&self.executor, self.selector_source) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err(
                "selectorSource names where an executor selector came from, and this request carries none"
                    .into(),
            ),
            (Some(selector), source) => {
                CheckPlacementOverride::new(selector.clone(), source.unwrap_or_default()).map(Some)
            }
        }
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    match (resource, item.mode) {
        (
            CairnResource::NodeChecks {
                project,
                number,
                exec_seq,
                node_id,
            },
            ChangeMode::Append,
        ) => {
            file(
                orch,
                request,
                index,
                item,
                dry_run,
                (project, *number, *exec_seq, node_id, None),
                applied_data,
            )
            .await
        }
        (
            CairnResource::TaskChecks {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            },
            ChangeMode::Append,
        ) => {
            file(
                orch,
                request,
                index,
                item,
                dry_run,
                (
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    Some(task_name.as_str()),
                ),
                applied_data,
            )
            .await
        }
        (CairnResource::ProjectCheckRequest { project, id }, ChangeMode::Patch) => {
            cancel(orch, request, index, item, dry_run, project, id).await
        }
        _ => Ok(None),
    }
}

type NodeAddress<'a> = (&'a String, i32, i32, &'a String, Option<&'a str>);

async fn file(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    (project, number, exec_seq, node_id, task_name): NodeAddress<'_>,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    let fail = |error: String| build_failure(index, item, error);
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| fail("mode=append requires payload {suite} or {suites}".into()))?;
    let payload: FilePayload = serde_json::from_value(payload.clone())
        .map_err(|error| fail(format!("invalid check request: {error}")))?;
    let suites = payload.suites().map_err(fail)?;
    let placement = payload.placement().map_err(fail)?;
    let db = orch.db.for_project(project).await;
    let project_id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project)
            .await
            .map_err(fail)?;
    let subject =
        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
            &db, project, number, exec_seq, node_id, task_name,
        )
        .await
        .map_err(fail)?;
    let writer = super::writer(orch, request).await.map_err(fail)?;
    let (requester_ref, requester_job_id) = match &writer {
        Writer::Operator => ("operator".to_string(), None),
        Writer::Run { job_id, home } => (home.clone(), Some(job_id.clone())),
    };
    // A thread owns no branch, so a request from one that names no revision
    // is about the project's base branch, the one head every thread shares.
    let mut adjustments = Vec::new();
    let revision = match payload.revision.clone() {
        Some(revision) => Some(revision),
        None if matches!(
            cairn_uri::NodeAddress::new(number, exec_seq, node_id),
            cairn_uri::NodeAddress::Thread { .. }
        ) =>
        {
            let base =
                cairn_core::internal::orchestrator::base_advance::load_project_default_branch(
                    &db,
                    &orch.config_dir,
                    &project_id,
                )
                .await
                .map_err(fail)?
                .ok_or_else(|| fail(requests::THREAD_REQUEST_NEEDS_A_REVISION.to_string()))?;
            adjustments.push(cairn_common::adjustment::Adjustment::new(
                "payload.revision",
                "absent",
                format!("`{base}`, the project's base branch"),
                "a thread owns no branch, so its check judges the base unless revision names another",
            ));
            Some(base)
        }
        None => None,
    };
    if dry_run {
        return Ok(Some(cairn_common::adjustment::with_summary(
            format!(
                "Would file {} check request(s) ({}) on behalf of {requester_ref}",
                suites.len(),
                suites.join(", ")
            ),
            &adjustments,
        )));
    }
    // Decided once, while the filer's run is in hand; a read that fails files
    // the request deferred rather than ahead of shipping work.
    let paced_origin = match request.run_id.as_deref() {
        Some(run_id) => cairn_core::internal::execution::pacing::run_paced_origin(orch, run_id)
            .await
            .unwrap_or(true),
        None => false,
    };
    let mut settled = requests::subscribe_settlements();
    let mut filed = Vec::new();
    let mut refused = Vec::new();
    for suite in suites {
        let spec = CheckRequestSpec {
            consumer: cairn_core::internal::execution::checks::CheckConsumer::Requested,
            cadence: Some("requested"),
            priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
            project_id: project_id.clone(),
            project_key: project.clone(),
            suite: suite.clone(),
            revision: revision.clone(),
            subject_job_id: subject.clone(),
            placement: placement.clone(),
            retry: payload.retry,
            requester_ref: requester_ref.clone(),
            requester_job_id: requester_job_id.clone(),
            selection: payload.selection,
            paced_origin,
        };
        match requests::file_check_request(orch, spec).await {
            Ok(request) => filed.push(request),
            Err(error) => refused.push(format!("{suite}: {error}")),
        }
    }
    if filed.is_empty() {
        return Err(fail(refused.join("\n")));
    }
    let request_db = requests::request_db(orch, &project_id)
        .await
        .map_err(fail)?;
    let _ = tokio::time::timeout(SETTLE_IN_REPLY, async {
        loop {
            if all_settled(&request_db, &project_id, &filed).await {
                return;
            }
            if settled.changed().await.is_err() {
                return;
            }
        }
    })
    .await;
    let mut lines = Vec::new();
    let mut data = Vec::new();
    for request in &filed {
        let row = requests::load_request(&request_db, &project_id, &request.id)
            .await
            .ok()
            .flatten();
        let state = row
            .as_ref()
            .map_or_else(|| "accepted".to_string(), |row| row.state.clone());
        let wait = requests::wait_line(&request.uri);
        let verdict = match &row {
            Some(row) if !row.is_open() => requests::request_answer(orch, request_db.clone(), row)
                .await
                .ok()
                .map(|answer| requests::verdict_words(&answer)),
            _ => None,
        };
        let joined = if request.joined {
            " (an identical open request; this is it)"
        } else {
            ""
        };
        let carry = request
            .carry
            .as_ref()
            .map(|carry| format!("; {carry}"))
            .unwrap_or_default();
        let replacements = match request.replacements.as_slice() {
            [] => String::new(),
            [one] => format!("; replaces your queued request {}", replacement_label(one)),
            many => format!(
                "; replaces your queued requests {}",
                many.iter()
                    .map(replacement_label)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        let elsewhere = requests::reuse_note(&request_db, &project_id, &request.id)
            .await
            .map(|(note, _)| note);
        let elsewhere_clause = elsewhere
            .as_deref()
            .map(|note| format!(". Recorded elsewhere: {note}"))
            .unwrap_or_default();
        match &verdict {
            Some(verdict) => lines.push(format!(
                "{} {}: {verdict}{joined}{carry}{replacements}{elsewhere_clause}",
                request.suite, request.uri
            )),
            None => lines.push(format!(
                "{} {} is {state}{joined}{carry}{replacements}{elsewhere_clause}; nothing is placed for you but the check. Either end your turn and its outcome wakes you when it settles (no call needed), or stay in this turn and wait for it: {wait}",
                request.suite, request.uri
            )),
        }
        data.push(serde_json::json!({
            "id": request.id,
            "uri": request.uri,
            "suite": request.suite,
            "state": state,
            "joined": request.joined,
            "carry": request.carry,
            "replacements": request.replacements,
            "verdict": verdict,
            "recordedElsewhere": elsewhere,
            "waitFor": wait,
        }));
    }
    lines.extend(refused.iter().map(|reason| format!("Refused: {reason}")));
    *applied_data = Some(serde_json::json!({ "requests": data, "refused": refused }));
    Ok(Some(cairn_common::adjustment::with_summary(
        lines.join("\n"),
        &adjustments,
    )))
}

fn replacement_label(request: &requests::ReplacedRequest) -> String {
    let short_sha: String = request.filing_sha.chars().take(8).collect();
    format!("{} on `{short_sha}`", request.number)
}

async fn all_settled(db: &LocalDb, project_id: &str, filed: &[requests::FiledRequest]) -> bool {
    for request in filed {
        match requests::load_request(db, project_id, &request.id).await {
            Ok(Some(row)) if !row.is_open() => {}
            _ => return false,
        }
    }
    true
}

async fn cancel(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    id: &str,
) -> ResourceMutationResult<Option<String>> {
    let fail = |error: String| build_failure(index, item, error);
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| fail("mode=patch requires payload {action:\"cancel\"}".into()))?;
    match payload_non_empty_str(payload, "action", &[]) {
        Some("cancel") => {}
        other => {
            return Err(fail(format!(
                "payload.action must be 'cancel', got {}",
                other.map_or_else(|| "nothing".to_string(), |action| format!("'{action}'"))
            )))
        }
    }
    let db = orch.db.for_project(project).await;
    let project_id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project)
            .await
            .map_err(fail)?;
    let request_db = requests::request_db(orch, &project_id)
        .await
        .map_err(fail)?;
    let (row, legacy) = requests::load_request_by_segment(&request_db, &project_id, id)
        .await
        .map_err(fail)?
        .ok_or_else(|| {
            fail(format!(
                "Nothing was cancelled: no check request `{id}` in {project}."
            ))
        })?;
    let adjustments: Vec<_> = legacy
        .then(|| {
            let received = CairnResource::ProjectCheckRequest {
                project: project.to_string(),
                id: id.to_string(),
            }
            .to_uri();
            cairn_db::storage::address_numbers::legacy_adjustment(&received, &row.uri(project))
        })
        .into_iter()
        .collect();
    // A finished request is a fact anyone may learn: reporting how it ended
    // changes nothing, so it needs no authority.
    if !row.is_open() {
        let ended = requests::CheckRequestAnswer::of_settled(&row)
            .map(|answer| requests::verdict_words(&answer))
            .unwrap_or_else(|| requests::standing(&row));
        return Ok(Some(cairn_common::adjustment::with_summary(
            format!(
                "Nothing to cancel: check request {} ({}, {}) had already finished as {}: {ended}.",
                row.number,
                row.uri(project),
                row.suite,
                row.state
            ),
            &adjustments,
        )));
    }
    let writer = super::writer(orch, request).await.map_err(fail)?;
    let canceller = authorize(orch, request, &request_db, &writer, &row, project)
        .await
        .map_err(fail)?;
    let by = match &canceller {
        Canceller::Direct => writer.principal().to_string(),
        // The thread is whose standing the cancel rests on; a task acting for
        // it is still named as the one that made the call.
        Canceller::ParentThread(thread) if thread == writer.principal() => thread.clone(),
        Canceller::ParentThread(thread) => {
            format!("{thread} (acting through {})", writer.principal())
        }
    };
    if dry_run {
        return Ok(Some(cairn_common::adjustment::with_summary(
            format!(
                "Would cancel check request {} ({}) on behalf of {by}",
                row.number, row.suite
            ),
            &adjustments,
        )));
    }
    let cancelled = match canceller {
        Canceller::Direct => requests::cancel_check_request(orch, &request_db, &row, &by).await,
        Canceller::ParentThread(_) => {
            requests::cancel_check_request_for_parent_thread(orch, &request_db, &row, &by).await
        }
    };
    cancelled
        .map(|summary| {
            Some(cairn_common::adjustment::with_summary(
                summary,
                &adjustments,
            ))
        })
        .map_err(fail)
}

/// Who may cancel an open request, and so how its requester hears of it.
enum Canceller {
    /// The operator, the requester, or a live node on the requester's branch,
    /// cancelling in its own name.
    Direct,
    /// The thread the requester's issue is parented to, by its canonical URI.
    ParentThread(String),
}

/// The operator, the requester, a live node on the requester's branch, or the
/// thread the requester's issue is parented to (its session or a task it
/// spawned), the edge read as it stands now.
async fn authorize(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    writer: &Writer,
    row: &requests::CheckRequestRow,
    project: &str,
) -> Result<Canceller, String> {
    let Writer::Run { job_id, .. } = writer else {
        return Ok(Canceller::Direct);
    };
    if let Some(requester) = &row.requester_job_id {
        if job_id == requester
            || cairn_core::internal::orchestrator::base_advance::shares_live_branch(
                db, job_id, requester,
            )
            .await?
        {
            return Ok(Canceller::Direct);
        }
    }
    let parent = requests::requester_parent_thread(db, row).await?;
    if let Some((thread_id, thread_uri)) = &parent {
        let caller_thread = super::threads::run_thread_id(orch, request).await;
        if caller_thread.as_ref() == Some(thread_id) {
            return Ok(Canceller::ParentThread(thread_uri.clone()));
        }
    }
    let parent = parent
        .map(|(_, uri)| format!(" the thread its issue is parented to ({uri}),"))
        .unwrap_or_default();
    Err(format!(
        "Refused: check request {} ({}) was filed by {}. Only that node, a node sharing its branch,{parent} or the operator may cancel it. Nothing was cancelled.",
        row.number,
        row.uri(project),
        row.requester_ref
    ))
}
