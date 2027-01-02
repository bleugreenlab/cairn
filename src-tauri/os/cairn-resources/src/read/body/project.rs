use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::check_results::read_project_check_results;
use crate::common::reject_query_params;
use crate::project::{read_project, read_project_issues};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::Project { project } => off_frame(|| async move {
            if find_query_value(&params, "search").is_some() {
                Err(format!(
                    "search is not a key of cairn://p/{project}; use \
                     search({{items:[{{query:\"...\", scope:\"cairn://p/{project}\"}}]}})"
                ))
            } else if let Some(error) = reject_query_params("project", &params) {
                Err(error)
            } else {
                read_project(orch, &project).await
            }
        }).await?,
        CairnResource::ProjectNotices { project } => off_frame(|| async move {
            match reject_query_params("project notices", &params) {
                Some(error) => Err(error),
                None => {
                    cairn_core::internal::resource_notices::render_project(orch, &project).await
                }
            }
        }).await?,
        CairnResource::ProjectIssues { project } => off_frame(|| async move {
            read_project_issues(db, &project, &params, ReadLimits::for_request(request)).await
        }).await?,
        CairnResource::Posts => off_frame(|| async move {
            crate::posts::read_corpus(orch, request, &params, ReadLimits::for_request(request))
                .await
        }).await?,
        CairnResource::Post { id } => off_frame(|| async move {
            crate::posts::read_post(&orch.db.local, Some(orch), id, &params).await
        }).await?,
        CairnResource::PostComment {
            post_id,
            comment_id,
        } => off_frame(|| async move {crate::posts::read_post_comment(&orch.db.local, post_id, comment_id).await}).await?,
        CairnResource::ProjectPosts { project } => off_frame(|| async move {
            crate::posts::read_posts(
                &orch.db.local,
                cairn_core_base::storage::PostScope::Project(&project),
                &params,
                ReadLimits::for_request(request),
            )
            .await
        }).await?,
        CairnResource::ProjectTenets { project } => off_frame(|| async move {
            crate::tenets::read_collection(db, &project, &params, ReadLimits::for_request(request))
                .await
        }).await?,
        CairnResource::ProjectTenet { project, key } => off_frame(|| async move {
            if params.iter().any(|param| param.key == "judgement") {
                crate::tenets::read_judgement(orch, db, &project, &key, &params).await
            } else {
                crate::tenets::read_entity(db, &project, &key, &params).await
            }
        }).await?,
        CairnResource::ProjectAll { project } => off_frame(|| async move {
            match reject_query_params("project-wide notices", &params) {
                Some(error) => Err(error),
                None => Ok(format!(
                    "# {all}\n\nThe project {project} as one audience. Append `content` here to send a passive notice to every open top-level thread of the project but your own: it rides along at each thread's next turn and never wakes one. A child thread is not told; its parent hears for it. Nothing is stored here to read; each notice is one fact in {events}.\n",
                    all = cairn_uri::build_project_all_uri(&project),
                    events = cairn_uri::build_project_events_uri(&project),
                )),
            }
        }).await?,
        CairnResource::ProjectCodemap { project } => off_frame(|| async move {
            crate::codemap::read_codemap(orch, db, &project, &params).await
        }).await?,
        CairnResource::ProjectMap { project } => off_frame(|| async move {
            crate::project_map::read_project_map(
                orch,
                db,
                &project,
                &params,
                ReadLimits::for_request(request),
            )
            .await
        }).await?,
        CairnResource::ProjectQueue { project } => off_frame(|| async move {
            if let Some(error) = reject_query_params("execution queue", &params) {
                Err(error)
            } else {
                crate::queue::read_project_queue(orch, &project).await
            }
        }).await?,
        CairnResource::ProjectHome { project } => off_frame(|| async move {
            crate::home::read_project_home(db, &project, &params, ReadLimits::for_request(request))
                .await
        }).await?,
        CairnResource::ProjectHeadlines { project } => off_frame(|| async move {
            crate::headlines::read_project_headlines(
                db,
                &project,
                &params,
                ReadLimits::for_request(request),
            )
            .await
        }).await?,
        CairnResource::ProjectThreads { project } => off_frame(|| async move {
            if let Some(error) = reject_query_params("project threads", &params) {
                Err(error)
            } else {
                crate::threads::read_project_threads(db, &project).await
            }
        }).await?,
        thread @ CairnResource::Thread { .. } => off_frame(|| async move {
            let Some((project, home, path)) = cairn_uri::thread_home_path(&thread) else {
                return Err(format!("{} names no thread", thread.to_uri()));
            };
            let name = home.path();
            let selection = match crate::thread_seed::ChildSelection::from_query(
                find_query_value(&params, "children"),
            ) {
                Ok(selection) => selection,
                Err(error) => return Err(error),
            };
            let mut overview =
                match cairn_core::internal::execution::jobs::liveness::WorkObserver::read(orch)
                    .await
                {
                    Ok(observer) => {
                        crate::threads::read_thread(
                            db, &orch.db.all_dbs().await, &project, &home, &path, selection, &observer,
                        )
                        .await?
                    }
                    Err(error) => return Err(format!("Failed to read thread '{name}': {error}")),
                };
            if path.is_empty() {
                if let Ok(Some(thread_id)) =
                    crate::threads::resolve_thread_id(db, &project, &home).await
                {
                    overview.push_str(
                        &crate::vcs::branch_summaries(
                            orch,
                            db,
                            &project,
                            crate::vcs::BranchSummaryScope::Thread(thread_id, selection),
                        )
                        .await,
                    );
                }
            }
            Ok(overview)
        }).await?,
        CairnResource::ThreadChildren { project, home } => off_frame(|| async move {
            crate::threads::read_thread_children(db, &project, &home).await
        }).await?,
        CairnResource::ThreadQueue { project, home } => off_frame(|| async move {
            if let Some(error) = reject_query_params("thread queue", &params) {
                Err(error)
            } else {
                crate::threads::read_thread_queue(orch, db, &project, &home).await
            }
        }).await?,
        CairnResource::ProjectCheckResults { project, revision } => off_frame(|| async move {
            read_project_check_results(
                orch,
                request,
                &project,
                &revision,
                &params,
                ReadLimits::for_request(request),
            )
            .await
        }).await?,
        CairnResource::ProjectCheckRequest { project, id } => off_frame(|| async move {
            match params.iter().find(|param| param.key != "format") {
                Some(param) => Err(format!(
                    "Unsupported query parameter for a check request: {}",
                    param.key
                )),
                None => match find_query_value(&params, "format") {
                    None | Some("json") => {
                        crate::check_requests::read_check_request(
                            orch,
                            &project,
                            &id,
                            find_query_value(&params, "format").is_some(),
                        )
                        .await
                    }
                    Some(other) => {
                        Err(format!("Unsupported check request format `{other}`: expected format=json"))
                    }
                },
            }
        }).await?,
        CairnResource::ProjectRequest { project, id } => off_frame(|| async move {
            match params.iter().find(|param| param.key != "format") {
                Some(param) => Err(format!("Unsupported query parameter for a request: {}", param.key)),
                None => match find_query_value(&params, "format") {
                    None | Some("json") => {
                        crate::request_lifecycle::read_request(
                            orch,
                            &project,
                            &id,
                            find_query_value(&params, "format").is_some(),
                        )
                        .await
                    }
                    Some(other) => {
                        Err(format!("Unsupported request format `{other}`: expected format=json"))
                    }
                },
            }
        }).await?,
        CairnResource::ProjectCheckObservation { project, handle } => off_frame(|| async move {
            if let Some(error) = reject_query_params("check observation", &params) {
                Err(error)
            } else {
                off_frame(|| {
                    crate::check_results::read_project_check_observation(orch, &project, &handle)
                })
                .await
            }
        }).await?,
        CairnResource::ProjectImages { project, scope } => off_frame(|| async move {
            if let Some(error) = reject_query_params("project images", &params) {
                Err(error)
            } else {
                crate::project::read_project_images(db, &project, &scope).await
            }
        }).await?,
        CairnResource::ProjectAttachments { project, scope } => off_frame(|| async move {
            if let Some(error) = reject_query_params("attachments", &params) {
                Err(error)
            } else {
                crate::project::read_project_attachments(db, &project, &scope).await
            }
        }).await?,
        other => unreachable!("{other:?} is not routed to the project bodies"),
    };
    Ok(body)
}
