use super::super::build_failure;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::roadmaps::{self, Actor};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

async fn actor(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
) -> Result<Actor, String> {
    if request.is_desktop_operator() {
        return Ok(Actor::Operator);
    }
    super::threads::acting_thread_in_project(orch, request, project)
        .await
        .map(|(id, name)| Actor::Thread { id, name })
        .ok_or_else(|| {
            "a roadmap is written by a thread of this project or the operator: this request acts for neither"
                .to_string()
        })
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (project, slug) = match resource {
        CairnResource::ProjectRoadmaps { project } => (project, None),
        CairnResource::ProjectRoadmap { project, slug } => (project, Some(slug.as_str())),
        _ => return Ok(None),
    };
    let fail = |error: String| build_failure(index, item, error);
    let empty = serde_json::Value::Object(Default::default());
    let payload = item.payload.as_ref().unwrap_or(&empty);
    let summary = match (slug, item.mode) {
        (None, ChangeMode::Append) => {
            let spec = roadmaps::parse_create(payload).map_err(fail)?;
            let actor = actor(orch, request, project).await.map_err(fail)?;
            roadmaps::create(orch, project, &actor, spec, dry_run).await
        }
        (Some(slug), ChangeMode::Patch) => {
            let patch = roadmaps::parse_patch(payload).map_err(fail)?;
            let actor = actor(orch, request, project).await.map_err(fail)?;
            roadmaps::patch(orch, project, slug, &actor, patch, dry_run).await
        }
        (_, mode) => Err(format!(
            "roadmaps take append on the collection and patch on one roadmap, not {mode:?}"
        )),
    };
    summary.map(Some).map_err(fail)
}
