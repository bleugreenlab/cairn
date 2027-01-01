use super::super::{build_failure, payload_str};
use super::{resolution_attribution, writer, Writer};
use cairn_common::contract::ChangeItem;
use cairn_common::pr_action::PrAction;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core_base::resource_support::values::ResourceMutationResult;

pub(super) struct PrActionWrite<'a> {
    pub orch: &'a Orchestrator,
    pub request: &'a McpCallbackRequest,
    pub index: usize,
    pub item: &'a ChangeItem,
    pub payload: &'a serde_json::Value,
    pub dry_run: bool,
    pub held_store: Option<&'a JjStoreGuard>,
    pub project: &'a str,
    pub owner_id: &'a str,
    pub subject: &'a str,
}

pub(super) async fn run(
    write: PrActionWrite<'_>,
    action: PrAction,
) -> ResourceMutationResult<String> {
    let PrActionWrite {
        orch,
        request,
        index,
        item,
        payload,
        dry_run,
        held_store,
        project,
        owner_id,
        subject,
    } = write;
    if held_store.is_some() {
        return Err(build_failure(
            index,
            item,
            "a pull-request action cannot run while this write holds the project's version-control store lock; send the patch carrying `action` as its own write",
        ));
    }
    let precondition = cairn_core_base::merge_requests::resolution::parse_merge_precondition(
        payload.get("precondition"),
        action.as_str(),
    )
    .map_err(|error| build_failure(index, item, error))?;
    let reason = match payload.get("reason") {
        None => None,
        Some(_) if action != PrAction::CancelMerge => {
            return Err(build_failure(
                index,
                item,
                "payload.reason is only accepted with action='cancel_merge'",
            ));
        }
        Some(value) => match value
            .as_str()
            .map(str::trim)
            .filter(|text| !text.is_empty())
        {
            Some(text) => Some(text),
            None => {
                return Err(build_failure(
                    index,
                    item,
                    "payload.reason must be a non-empty string",
                ));
            }
        },
    };
    let db = orch.db.for_project(project).await;
    let (mr_context, waited) = cairn_pr::resolve_artifact_pr_context(
        &db,
        owner_id,
        !dry_run && action != PrAction::CancelMerge,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    let job_id = mr_context.job_id.clone();
    let forge_refusal = |error: String| {
        let job_id = job_id.clone();
        async move {
            let caller = match writer(orch, request).await {
                Ok(Writer::Run { job_id, .. }) => Some(job_id),
                Ok(Writer::Operator) | Err(_) => None,
            };
            cairn_pr::actions::forge_wait::refused_for_unreachable_forge(
                orch,
                &job_id,
                caller.as_deref(),
                action.as_str(),
                error,
            )
            .await
        }
    };
    let action_failure = |error: String| {
        let error = match waited.as_deref() {
            Some(note) => format!("{note}\n{error}"),
            None => error,
        };
        build_failure(index, item, error)
    };
    let method = payload_str(payload, "method", &[]).map(str::to_owned);
    let summary = match action {
        PrAction::Merge => {
            if dry_run {
                let suffix = method
                    .as_deref()
                    .map(|m| format!(" (method={m})"))
                    .unwrap_or_default();
                let gate = precondition
                    .map(|_| " (precondition=pinBump)")
                    .unwrap_or_default();
                format!("Would merge PR for {subject}{suffix}{gate}")
            } else {
                match cairn_pr::actions::merge_pr_for_job_preserving_run(
                    orch,
                    &job_id,
                    method,
                    resolution_attribution(orch, request).await,
                    precondition,
                    request.run_id.as_deref(),
                    None,
                )
                .await
                {
                    Ok(reply) => reply,
                    Err(error) => return Err(action_failure(forge_refusal(error).await)),
                }
            }
        }
        PrAction::MergeWhenReady => {
            let caller = writer(orch, request).await.map_err(action_failure)?;
            let (attribution, subscriber_job_id) = match caller {
                Writer::Operator => (
                    cairn_pr::actions::PrResolutionAttribution::operator_ui(),
                    None,
                ),
                Writer::Run { home, job_id } => (
                    cairn_pr::actions::PrResolutionAttribution::agent(home),
                    Some(job_id),
                ),
            };
            if dry_run {
                format!("Would arm a head-pinned merge for {subject}")
            } else {
                cairn_pr::armed_merge::arm(
                    orch,
                    &db,
                    &mr_context,
                    cairn_pr::armed_merge::ArmMerge {
                        method,
                        precondition,
                        attribution,
                        subscriber_job_id,
                        response_run_id: request.run_id.as_deref(),
                    },
                )
                .await
                .map_err(action_failure)?
            }
        }
        PrAction::CancelMerge => {
            writer(orch, request).await.map_err(action_failure)?;
            if dry_run {
                format!("Would cancel the armed merge for {subject}")
            } else {
                cairn_pr::armed_merge::cancel(orch, &db, &mr_context.mr_id, reason)
                    .await
                    .map_err(action_failure)?
                    .reply
            }
        }
        PrAction::Close => {
            if dry_run {
                cairn_pr::close::close_preview(
                    cairn_pr::close::assess_close(orch, &job_id).await,
                    subject,
                )
            } else {
                cairn_pr::close::close_pr_for_job(
                    orch,
                    &job_id,
                    resolution_attribution(orch, request).await,
                )
                .await
                .map_err(action_failure)?
            }
        }
        PrAction::Refresh => {
            if dry_run {
                format!("Would refresh PR for {subject}")
            } else {
                let barrier =
                    cairn_core::internal::runs::batches::held::job_commit_barrier(orch, &job_id)
                        .await;
                match cairn_pr::actions::refresh_pr_for_job(orch, &job_id).await {
                    Ok(cache) => barrier.prefix(format!(
                        "Refreshed {} for {subject}",
                        cairn_core_base::merge_requests::snapshot::refreshed_summary(&cache)
                    )),
                    Err(error) => {
                        return Err(action_failure(barrier.prefix(forge_refusal(error).await)))
                    }
                }
            }
        }
        PrAction::Publish => {
            if dry_run {
                format!("Would publish the PR branch for {subject}")
            } else {
                match cairn_pr::actions::publish_pr_branch_for_job(orch, &job_id).await {
                    Ok(reply) => reply,
                    Err(error) => return Err(action_failure(forge_refusal(error).await)),
                }
            }
        }
    };
    Ok(match waited {
        Some(note) => format!("{note}\n{summary}"),
        None => summary,
    })
}
