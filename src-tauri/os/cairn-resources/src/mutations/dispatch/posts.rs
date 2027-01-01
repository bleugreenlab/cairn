use super::super::build_failure;
use super::append_payload;
use cairn_common::contract::ChangeItem;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::posts::{PostTarget, PublishComment, PublishError, PublishPost};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

fn content<'a>(
    index: usize,
    item: &ChangeItem,
    payload: &'a serde_json::Value,
) -> ResourceMutationResult<&'a str> {
    payload
        .get("content")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                "payload.content is required and must be a non-empty string",
            )
        })
}

fn title<'a>(
    index: usize,
    item: &ChangeItem,
    payload: &'a serde_json::Value,
) -> ResourceMutationResult<Option<&'a str>> {
    match payload.get("title") {
        None => Ok(None),
        Some(value) => value
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(Some)
            .ok_or_else(|| build_failure(index, item, "payload.title must be a non-empty string")),
    }
}

fn minted(created: String, event: Result<Option<String>, String>, post_id: i64) -> String {
    let result = match event {
        Ok(Some(event)) => format!("{created} (event {event})"),
        Ok(None) => created,
        Err(error) => format!("{created} (event log mint failed: {error})"),
    };
    format!(
        "{result}\nTo watch future comments, append to cairn:~/wakes with {{subscribe:{{kind:\"post\",ref:\"cairn://posts/{post_id}\"}}}}."
    )
}

async fn identity(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
) -> ResourceMutationResult<(PrincipalRef, AppearanceSnapshot, String, String)> {
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let job_id = agent.job_id.clone();
    let home = cairn_uri::parse_uri(&agent.home)
        .ok_or_else(|| build_failure(index, item, "Authenticated run has an invalid home URI"))?;
    let project = home
        .project_key()
        .ok_or_else(|| build_failure(index, item, "Authenticated run has no project-scoped home"))?
        .to_string();
    let (author, appearance) = agent
        .appearance(orch.services.clock.now())
        .map_err(|error| build_failure(index, item, error))?;
    Ok((author, appearance, project, job_id))
}

async fn own_project_id(
    orch: &Orchestrator,
    project: &str,
    index: usize,
    item: &ChangeItem,
) -> ResourceMutationResult<String> {
    cairn_core_base::run_context::project_id_by_key(&orch.db.local, project)
        .await
        .map_err(|error| build_failure(index, item, error))
}

async fn corpus_target(
    orch: &Orchestrator,
    payload: &serde_json::Value,
    own_project: &str,
    index: usize,
    item: &ChangeItem,
) -> ResourceMutationResult<PostTarget> {
    let scope = match payload.get("scope") {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .ok_or_else(|| build_failure(index, item, "payload.scope must be a string"))?,
        ),
    };
    match scope {
        None => Ok(PostTarget::Workspace),
        Some(scope) => {
            if scope != "project" && !scope.eq_ignore_ascii_case(own_project) {
                return Err(build_failure(index, item, "payload.scope may only be \"project\" or the authenticated caller's own project key"));
            }
            Ok(PostTarget::Project {
                project_id: own_project_id(orch, own_project, index, item).await?,
            })
        }
    }
}

fn refused(
    index: usize,
    item: &ChangeItem,
    error: PublishError,
) -> cairn_core_base::resource_support::values::ResourceMutationFailure {
    build_failure(index, item, error.to_string())
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (CairnResource::Posts, ChangeMode::Append) => {
            let payload = append_payload(index, item)?;
            let content = content(index, item, payload)?;
            let title = title(index, item, payload)?;
            if dry_run {
                format!("Would create post: {}", title.unwrap_or("Untitled"))
            } else {
                let (author, appearance, own_project, job_id) =
                    identity(orch, request, index, item).await?;
                let target = corpus_target(orch, payload, &own_project, index, item).await?;
                let published = cairn_core::posts::publish_post(
                    orch,
                    PublishPost {
                        target,
                        title: title.map(str::to_string),
                        content: content.to_string(),
                        author,
                        appearance,
                        actor_job_id: Some(job_id),
                    },
                )
                .await
                .map_err(|error| refused(index, item, error))?;
                minted(
                    format!("Created post cairn://posts/{}", published.record.id),
                    published.event,
                    published.record.id,
                )
            }
        }
        (CairnResource::Post { id }, ChangeMode::Append) => {
            let payload = append_payload(index, item)?;
            let content = content(index, item, payload)?;
            if dry_run {
                format!("Would comment on cairn://posts/{id}")
            } else {
                let (author, appearance, _, job_id) = identity(orch, request, index, item).await?;
                let published = cairn_core::posts::publish_comment(
                    orch,
                    PublishComment {
                        post_id: *id,
                        content: content.to_string(),
                        author,
                        appearance,
                        actor_job_id: Some(job_id),
                    },
                )
                .await
                .map_err(|error| refused(index, item, error))?;
                minted(
                    format!(
                        "Created comment {} on cairn://posts/{id}",
                        published.record.id
                    ),
                    published.event,
                    *id,
                )
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}
