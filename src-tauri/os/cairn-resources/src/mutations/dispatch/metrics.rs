//! Project metric mutation dispatch: define (`append` to `cairn:@/metrics`),
//! push (`append` to a metric), change, transfer and retire (`patch`). The
//! service is cairn-core `orchestrator::wakes::metrics`.

use super::super::build_failure;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::wakes::metrics::{self, payload, Actor};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::project_services::authority::ServiceRunRole;
use cairn_core::internal::project_services::ServiceOwner;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

const RUN_LESS: &str = "metrics are written by a thread's own run, its service, or the desktop operator; this request is none of them";
const NO_THREAD: &str = "only a thread of this project, or the operator, defines and changes metrics: this run acts for no thread of it";

/// Who a metric write acts as. A thread's own run (or one of its tasks) acts
/// as that thread; only a desktop-operator origin is the operator. A service may only
/// push, and only a thread's service, as its owning thread: the metric's
/// owner is rechecked against it when the reading is accepted.
async fn actor(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    push: bool,
) -> Result<Actor, String> {
    // The operator is a positive fact of the request's origin, never the
    // absence of a run: an unverified local process, a relayed run-less
    // process or an outside client speaks for no one here.
    if request.is_desktop_operator() {
        return Ok(Actor::Operator);
    }
    if request.row_write_origin().is_some() {
        return Err("a page's row write does not write metrics".to_string());
    }
    let run_id = match request.run_id.as_deref().filter(|run| !run.is_empty()) {
        Some(run_id) if !request.speaks_for_no_run() => run_id,
        _ => return Err(RUN_LESS.to_string()),
    };
    if let Some(service) = orch.project_services.runs.get(run_id) {
        let refused = |why: &str| format!("service `{}` {why}", service.service);
        if !push {
            return Err(refused(
                "may only push readings to a metric its thread owns; defining, changing and retiring are its thread's",
            ));
        }
        // The owning thread by its stable id, never re-resolved by name: a
        // renamed owner's freed name may belong to another thread now.
        let ServiceOwner::Thread {
            id: owner_id,
            name: owner,
        } = &service.owner
        else {
            return Err(refused(
                "is a project service; only a thread's service pushes, to a metric its thread owns",
            ));
        };
        if service.project_key != cairn_uri::canonical_project(project) {
            return Err(refused("pushes only to its own project's metrics"));
        }
        if let ServiceRunRole::Delegated { scope, .. } = &service.role {
            if scope.writable_thread() != Some(owner.as_str()) {
                return Err(refused(
                    "pushes only while acting for its own thread, and this call acts for another",
                ));
            }
        }
        // An authority check only: the writer of a service push is the
        // service acting for this thread, not the thread itself.
        return Ok(Actor::Thread {
            id: owner_id.clone(),
            name: owner.clone(),
        });
    }
    super::threads::acting_thread_in_project(orch, request, project)
        .await
        .map(|(id, name)| Actor::Thread { id, name })
        .ok_or_else(|| NO_THREAD.to_string())
}

fn with_adjustments(summary: String, adjusted: &[String]) -> String {
    if adjusted.is_empty() {
        return summary;
    }
    format!("{summary}\nAdjusted: {}", adjusted.join("; "))
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (project, name) = match resource {
        CairnResource::ProjectMetrics { project } => (project, None),
        CairnResource::ProjectMetric { project, name } => (project, Some(name.as_str())),
        CairnResource::ThreadMetrics { project, .. } => {
            return Err(build_failure(
                index,
                item,
                format!(
                    "a thread's metrics are a view: define one by appending to cairn://p/{project}/metrics"
                ),
            ))
        }
        CairnResource::NodeMetrics { project, .. } => {
            return Err(build_failure(
                index,
                item,
                format!("an issue's node owns no metrics: a thread defines them at cairn://p/{project}/metrics"),
            ))
        }
        _ => return Ok(None),
    };
    let fail = |error: String| build_failure(index, item, error);
    let empty = serde_json::Value::Object(Default::default());
    let payload = item.payload.as_ref().unwrap_or(&empty);
    let summary = match (name, item.mode) {
        (None, ChangeMode::Append) => {
            let parsed = payload::parse_definition(payload).map_err(fail)?;
            let actor = actor(orch, request, project, false).await.map_err(fail)?;
            let summary =
                metrics::define_metric(orch, request, project, &actor, parsed.value, dry_run)
                    .await
                    .map_err(fail)?;
            with_adjustments(summary, &parsed.adjusted)
        }
        (Some(name), ChangeMode::Append) => {
            let push = payload::parse_push(payload, metrics::now_ms()).map_err(fail)?;
            let actor = actor(orch, request, project, true).await.map_err(fail)?;
            metrics::push_reading(orch, project, name, &actor, push, dry_run)
                .await
                .map_err(fail)?
        }
        (Some(name), ChangeMode::Patch) => {
            let parsed = payload::parse_patch(payload).map_err(fail)?;
            let actor = actor(orch, request, project, false).await.map_err(fail)?;
            let summary =
                metrics::patch_metric(orch, request, project, name, &actor, parsed.value, dry_run)
                    .await
                    .map_err(fail)?;
            with_adjustments(summary, &parsed.adjusted)
        }
        (None, mode) => {
            return Err(fail(format!(
                "the metrics collection takes append (define one), not {mode:?}"
            )))
        }
        (Some(_), mode) => {
            return Err(fail(format!(
                "a metric takes append (push a reading) or patch (change, transfer or retire it), not {mode:?}; it is never deleted"
            )))
        }
    };
    Ok(Some(summary))
}
