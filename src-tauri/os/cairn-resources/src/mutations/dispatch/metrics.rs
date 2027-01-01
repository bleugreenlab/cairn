use super::super::build_failure;
use cairn_attention::wakes::metrics::{self, payload, Actor};
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_fleet::project_services::runs::ServiceRunRole;
use cairn_fleet::project_services::ServiceOwner;
use cairn_uri::CairnResource;

const RUN_LESS: &str = "metrics are written by a thread's own run, its service, or the desktop operator; this request is none of them";
const NO_THREAD: &str = "only a thread of this project, or the operator, defines and changes metrics: this run acts for no thread of it";

async fn actor(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    push: bool,
) -> Result<Actor, String> {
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
        let ServiceOwner::Thread {
            id: owner_id,
            home: owner,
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
            if scope.writable_thread() != Some(owner) {
                return Err(refused(
                    "pushes only while acting for its own thread, and this call acts for another",
                ));
            }
        }
        return Ok(Actor::Thread {
            id: owner_id.clone(),
            name: owner.path(),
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
            ));
        }
        CairnResource::NodeMetrics { project, .. } => {
            return Err(build_failure(
                index,
                item,
                format!(
                    "an issue's node owns no metrics: a thread defines them at cairn://p/{project}/metrics"
                ),
            ));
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
            let summary = metrics::define_metric(
                &cairn_core::attention_host::measurements(orch),
                request,
                project,
                &actor,
                parsed.value,
                dry_run,
            )
            .await
            .map_err(fail)?;
            with_adjustments(summary, &parsed.adjusted)
        }
        (Some(name), ChangeMode::Append) => {
            let push = payload::parse_push(payload, metrics::now_ms()).map_err(fail)?;
            let actor = actor(orch, request, project, true).await.map_err(fail)?;
            metrics::push_reading(
                &cairn_core::attention_host::measurements(orch),
                project,
                name,
                &actor,
                push,
                dry_run,
            )
            .await
            .map_err(fail)?
        }
        (Some(name), ChangeMode::Patch) => {
            let parsed = payload::parse_patch(payload).map_err(fail)?;
            let actor = actor(orch, request, project, false).await.map_err(fail)?;
            let summary = metrics::patch_metric(
                &cairn_core::attention_host::measurements(orch),
                request,
                project,
                name,
                &actor,
                parsed.value,
                dry_run,
            )
            .await
            .map_err(fail)?;
            with_adjustments(summary, &parsed.adjusted)
        }
        (None, mode) => {
            return Err(fail(format!(
                "the metrics collection takes append (define one), not {mode:?}"
            )));
        }
        (Some(_), mode) => {
            return Err(fail(format!(
                "a metric takes append (push a reading) or patch (change, transfer or retire it), not {mode:?}; it is never deleted"
            )));
        }
    };
    Ok(Some(summary))
}
