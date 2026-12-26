use super::super::{build_failure, mode_name, payload_str};
use super::{resolution_attribution, writer, Writer};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_db::turso::params;
use cairn_mcp::handlers::comments_artifacts;
use cairn_uri::CairnResource;

async fn require_own_artifact_chain(
    orch: &Orchestrator,
    job_id: &str,
    node_id: &str,
    name: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let (owned_job_id, owned_name) = (job_id.to_string(), name.to_string());
    let held = db
        .read(move |conn| {
            let (job_id, name) = (owned_job_id.clone(), owned_name.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM artifacts
                          WHERE job_id = ?1
                            AND COALESCE(NULLIF(output_name, ''), artifact_type) = ?2
                          LIMIT 1",
                        params![job_id.as_str(), name.as_str()],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if held {
        Ok(())
    } else {
        Err(format!(
            "{node_id} has no `{name}` artifact of its own to confirm; a delegated task's output lives at its own `{node_id}/task/<task>` address and is never confirmed through its parent"
        ))
    }
}

async fn unread_reply(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    unread: &cairn_core::internal::execution::checkpoints::UnreadVersion,
) -> String {
    let current = unread.current_version;
    let current_text = crate::node::render_artifact_markdown(&unread.current_data);
    let shown = match (unread.vouched_version, unread.vouched_data.as_deref()) {
        (Some(vouched), Some(data)) => format!(
            "Here is what changed from v{vouched} to v{current}:\n\n```diff\n{}```",
            cairn_core::internal::execution::artifact_reads::version_diff(
                vouched,
                &crate::node::render_artifact_markdown(data),
                current,
                &current_text,
            )
        ),
        _ => format!("Here is the whole of v{current}:\n\n{current_text}"),
    };
    if let Some(run_id) = request.run_id.as_deref().filter(|run| !run.is_empty()) {
        if let Err(error) = cairn_core::internal::execution::artifact_reads::record_read(
            orch,
            run_id,
            &unread.job_id,
            unread.output_name.as_deref(),
            current,
        )
        .await
        {
            log::warn!("recording the confirmation reply as a read failed: {error}");
        }
    }
    format!("{unread}\n\n{shown}\n\nSend `confirmed:true` again to confirm v{current}.")
}

const ARTIFACT_ACTS: [(&str, &str); 3] = [
    ("confirmed", "confirms the gated artifact"),
    ("defer", "sets its pending gate aside"),
    ("action", "acts on the pull request the artifact presents"),
];

const TEXT_REPLACEMENT_KEYS: [&str; 4] = ["old_string", "new_string", "replace_all", "field"];

pub(super) const REPLACE_NEEDS_A_BODY: &str = "`replace` on an artifact writes its whole next version, so its payload carries the artifact's body: `{content}` for a document, `{title, content}` for a plan, `{title, body}` for a pull request, or the fields its schema declares. To change one field and keep the rest, send mode `patch`. Nothing was applied.";

const REPLACE_AS_NEW_VERSION: &str = "an artifact takes a whole new body as its next version";

pub(super) fn replace_as_new_version(
    index: usize,
    item: &ChangeItem,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<ChangeItem>> {
    if item.mode != ChangeMode::Replace
        || !matches!(
            resource,
            CairnResource::NodeArtifact { .. } | CairnResource::TaskArtifact { .. }
        )
    {
        return Ok(None);
    }
    let fields = item.payload.as_ref().and_then(serde_json::Value::as_object);
    if let Some(fields) = fields {
        if let Some((key, act)) = ARTIFACT_ACTS
            .iter()
            .find(|(key, _)| fields.contains_key(*key))
        {
            return Err(build_failure(
                index,
                item,
                format!(
                    "`replace` writes an artifact's whole body, and payload.{key} is not content: it {act}. Send it with mode `patch`, payload:{{{key}:...}}. Nothing was applied."
                ),
            ));
        }
        if let Some(key) = TEXT_REPLACEMENT_KEYS
            .iter()
            .find(|key| fields.contains_key(**key))
        {
            return Err(build_failure(
                index,
                item,
                format!(
                    "`replace` writes an artifact's whole body, and payload.{key} belongs to a text replacement inside one of its fields, which mode `patch` carries out. Send it with mode `patch`, or send the whole body with `replace`. Nothing was applied."
                ),
            ));
        }
    }
    if fields.is_none_or(serde_json::Map::is_empty) {
        return Err(build_failure(index, item, REPLACE_NEEDS_A_BODY));
    }
    let mut create = item.clone();
    create.mode = ChangeMode::Create;
    Ok(Some(create))
}

fn replaced_note(index: usize, version: Option<i32>) -> cairn_common::adjustment::Adjustment {
    cairn_common::adjustment::Adjustment::new(
        format!("changes[{index}].mode"),
        "`replace`",
        match version {
            Some(version) => format!("`create`, written as version {version}"),
            None => "`create`, the artifact's next version".to_string(),
        },
        REPLACE_AS_NEW_VERSION,
    )
}

fn note_replaced(summary: String, replaced: bool, index: usize, version: Option<i32>) -> String {
    if replaced {
        cairn_common::adjustment::with_summary(summary, &[replaced_note(index, version)])
    } else {
        summary
    }
}

async fn missing_payload(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    place: comments_artifacts::ArtifactPlace<'_>,
) -> cairn_core::internal::resource_support::values::ResourceMutationFailure {
    let is_patch = item.mode == ChangeMode::Patch;
    let refusal =
        comments_artifacts::missing_payload_refusal(orch, place, &item.target, is_patch).await;
    build_failure(index, item, refusal)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    held_store: Option<&cairn_core::internal::orchestrator::JjStoreGuard>,
    deferred_pr_sync: &mut Option<cairn_pr::actions::DeferredPrSync>,
    resume_gate: &mut Option<cairn_core::internal::execution::gates::resume_gate::ResumeGateWrite>,
    replaced: bool,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (
            CairnResource::NodeArtifact {
                project,
                number,
                exec_seq,
                node_id,
                name,
            },
            mode @ (ChangeMode::Create | ChangeMode::Patch),
        ) => {
            let Some(payload) = item.payload.as_ref() else {
                let place = comments_artifacts::ArtifactPlace {
                    project,
                    number: *number,
                    exec_seq: *exec_seq,
                    node: node_id,
                    task: None,
                    name: name.as_deref(),
                };
                return Err(missing_payload(orch, index, item, place).await);
            };
            let artifact_label = name.as_deref().unwrap_or("artifact");
            if matches!(mode, ChangeMode::Patch) && payload.get("defer").is_some() {
                let until =
                    cairn_core::internal::execution::gates::ask_conditions::defer_until(payload)
                        .map_err(|error| build_failure(index, item, error))?;
                let job_id = cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                    &orch.db.local,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let db = orch.db.for_project(project).await;
                let created_by = if request.is_desktop_operator() {
                    Some("operator".to_string())
                } else {
                    cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
                        .await
                        .ok()
                };
                cairn_core::internal::execution::gates::ask_conditions::defer(
                    orch,
                    &db,
                    &job_id,
                    name.as_deref(),
                    until,
                    created_by,
                    dry_run,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?
            } else if matches!(mode, ChangeMode::Patch) && payload.get("action").is_some() {
                if payload.get("confirmed").is_some() {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.action and payload.confirmed are mutually exclusive: they are two acts, so send the confirmation (payload:{confirmed:true}) and the pull-request action (payload:{action:\"...\"}) as two writes. Nothing was applied.",
                    ));
                }
                if held_store.is_some() {
                    return Err(build_failure(
                        index,
                        item,
                        "a pull-request action cannot run while this write holds the project's version-control store lock; send the artifact patch carrying `action` as its own write",
                    ));
                }
                let action = payload_str(payload, "action", &[]).ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        "payload.action must be a string (merge|merge_when_ready|cancel_merge|close|refresh|publish)",
                    )
                })?;
                if !matches!(
                    action,
                    "merge" | "merge_when_ready" | "cancel_merge" | "close" | "refresh" | "publish"
                ) {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "unknown PR action '{action}'; expected merge|merge_when_ready|cancel_merge|close|refresh|publish"
                        ),
                    ));
                }
                let precondition =
                    cairn_core::merge_requests::resolution::parse_merge_precondition(
                        payload.get("precondition"),
                        action,
                    )
                    .map_err(|error| build_failure(index, item, error))?;
                let job_id = cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                    &orch.db.local,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let db = orch.db.for_project(project).await;
                let (mr_context, waited) = cairn_pr::resolve_artifact_pr_context(
                    &db,
                    &job_id,
                    !dry_run && action != "cancel_merge",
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
                            action,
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
                let action_summary = match action {
                    "merge" => {
                        let method =
                            payload_str(payload, "method", &[]).map(|value| value.to_string());
                        if dry_run {
                            let suffix = method
                                .as_deref()
                                .map(|m| format!(" (method={m})"))
                                .unwrap_or_default();
                            let gate = precondition
                                .map(|_| " (precondition=pinBump)")
                                .unwrap_or_default();
                            format!("Would merge PR for {node_id}/{artifact_label}{suffix}{gate}")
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
                                Err(error) => {
                                    return Err(action_failure(forge_refusal(error).await))
                                }
                            }
                        }
                    }
                    "merge_when_ready" => {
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
                            format!("Would arm a head-pinned merge for {node_id}/{artifact_label}")
                        } else {
                            cairn_pr::armed_merge::arm(
                                orch,
                                &db,
                                &mr_context,
                                cairn_pr::armed_merge::ArmMerge {
                                    method: payload_str(payload, "method", &[]).map(str::to_owned),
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
                    "cancel_merge" => {
                        writer(orch, request).await.map_err(action_failure)?;
                        if dry_run {
                            format!("Would cancel the armed merge for {node_id}/{artifact_label}")
                        } else {
                            cairn_pr::armed_merge::cancel(orch, &db, &mr_context.mr_id)
                                .await
                                .map_err(action_failure)?
                        }
                    }
                    "close" => {
                        if dry_run {
                            cairn_pr::close::close_preview(
                                cairn_pr::close::assess_close(orch, &job_id).await,
                                &format!("{node_id}/{artifact_label}"),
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
                    "refresh" => {
                        if dry_run {
                            format!("Would refresh PR for {node_id}/{artifact_label}")
                        } else {
                            let barrier =
                                cairn_core::internal::runs::batches::held::job_commit_barrier(
                                    orch, &job_id,
                                )
                                .await;
                            let cache =
                                match cairn_pr::actions::refresh_pr_for_job(orch, &job_id).await {
                                    Ok(cache) => cache,
                                    Err(error) => {
                                        return Err(action_failure(
                                            barrier.prefix(forge_refusal(error).await),
                                        ))
                                    }
                                };
                            barrier.prefix(format!(
                                "Refreshed {} for {node_id}/{artifact_label}",
                                cairn_core::merge_requests::snapshot::refreshed_summary(&cache)
                            ))
                        }
                    }
                    "publish" => {
                        if dry_run {
                            format!("Would publish the PR branch for {node_id}/{artifact_label}")
                        } else {
                            match cairn_pr::actions::publish_pr_branch_for_job(orch, &job_id).await
                            {
                                Ok(reply) => reply,
                                Err(error) => {
                                    return Err(action_failure(forge_refusal(error).await))
                                }
                            }
                        }
                    }
                    other => {
                        return Err(build_failure(
                            index,
                            item,
                            format!(
                                "unknown PR action '{other}'; expected merge|merge_when_ready|cancel_merge|close|refresh|publish"
                            ),
                        ))
                    }
                };
                match waited {
                    Some(note) => format!("{note}\n{action_summary}"),
                    None => action_summary,
                }
            } else if matches!(mode, ChangeMode::Patch) && payload.get("confirmed").is_some() {
                let confirmed = payload.get("confirmed").and_then(|value| value.as_bool())
                    .ok_or_else(|| build_failure(index, item,
                        "payload.confirmed is the boolean true, which confirms the artifact: payload:{confirmed:true}"))?;
                if !confirmed {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.confirmed must be true to confirm a gated artifact; there is no 'unconfirm' (omit the key to edit artifact data)",
                    ));
                }
                let version = match payload.get("version") {
                    None | Some(serde_json::Value::Null) => None,
                    Some(value) => Some(value.as_i64().filter(|version| *version > 0).ok_or_else(|| {
                        build_failure(
                            index,
                            item,
                            "payload.version is the positive version number you are confirming: payload:{confirmed:true, version:3}. Omit it to confirm the version you last read. Nothing was applied.",
                        )
                    })?),
                };
                let confirmer = match request.run_id.as_deref().filter(|run| !run.is_empty()) {
                    Some(run_id) => {
                        cairn_core::internal::execution::checkpoints::Confirmer::AgentRun(
                            run_id.to_string(),
                        )
                    }
                    None => cairn_core::internal::execution::checkpoints::Confirmer::Unproven(
                        "resource write from outside a run",
                    ),
                };
                if dry_run {
                    let job_id =
                        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
                            &orch.db.local,
                            project,
                            *number,
                            *exec_seq,
                            node_id,
                            None,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    if let Some(name) = name.as_deref() {
                        require_own_artifact_chain(orch, &job_id, node_id, name)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                        cairn_core::internal::execution::gates::resume_gate::check_confirm_target(
                            orch, &job_id, name,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    }
                    cairn_core::internal::execution::checkpoints::check_confirmation(
                        orch, &job_id, &confirmer,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error.to_string()))?;
                    format!("Would confirm artifact {node_id}/{artifact_label}")
                } else {
                    let job_id = cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                        &orch.db.local,
                        project,
                        *number,
                        *exec_seq,
                        node_id,
                        None,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    if let Some(name) = name.as_deref() {
                        require_own_artifact_chain(orch, &job_id, node_id, name)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                        cairn_core::internal::execution::gates::resume_gate::check_confirm_target(
                            orch, &job_id, name,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    }
                    let confirmed =
                        cairn_core::internal::execution::checkpoints::confirm_gated_artifact_as(
                            orch,
                            &job_id,
                            &confirmer,
                            cairn_core::internal::execution::checkpoints::ConfirmTarget {
                                version,
                                chain: name.clone(),
                                artifact_id: None,
                            },
                        )
                        .await;
                    let confirmed = match confirmed {
                        Ok(confirmed) => confirmed,
                        Err(
                            cairn_core::internal::execution::checkpoints::ConfirmError::Unread(
                                unread,
                            ),
                        ) => {
                            return Err(build_failure(
                                index,
                                item,
                                unread_reply(orch, request, &unread).await,
                            ))
                        }
                        Err(error) => return Err(build_failure(index, item, error.to_string())),
                    };
                    let summary = match confirmed {
                        cairn_core::internal::execution::checkpoints::Confirmed::Now { version } => {
                            format!("Confirmed {node_id}/{artifact_label} v{version}; gate resolved")
                        }
                        cairn_core::internal::execution::checkpoints::Confirmed::NowWaitingForChildren { version, children } => format!(
                            "Confirmed {node_id}/{artifact_label} v{version}; the issue is waiting for these direct child issues to resolve:\n  {}",
                            children.join("\n  ")
                        ),
                        cairn_core::internal::execution::checkpoints::Confirmed::Already { at } => format!(
                            "Artifact {node_id}/{artifact_label} was already confirmed{}; nothing changed",
                            chrono::DateTime::from_timestamp(at, 0)
                                .map(|at| format!(" at {}", at.format("%Y-%m-%d %H:%M UTC")))
                                .unwrap_or_default()
                        ),
                        cairn_core::internal::execution::checkpoints::Confirmed::Ungated => format!(
                            "Artifact {node_id}/{artifact_label} has no confirmation gate; nothing changed"
                        ),
                    };
                    summary
                }
            } else if dry_run {
                comments_artifacts::preview_artifact_change(
                    orch,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                    name.as_deref(),
                    payload,
                    matches!(mode, ChangeMode::Patch),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                note_replaced(
                    format!(
                        "Would {} artifact {node_id}/{artifact_label}",
                        mode_name(mode)
                    ),
                    replaced,
                    index,
                    None,
                )
            } else {
                // WHY: under a held store lock no network call may run and the barrier push would
                // need the lock; the holder pushes and syncs the pull request after releasing it.
                let gated_live = artifact_label == "create-pr" && held_store.is_none();
                let mut gate = None;
                let barrier = if gated_live {
                    match cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                        &orch.db.local,
                        project,
                        *number,
                        *exec_seq,
                        node_id,
                        None,
                    )
                    .await
                    {
                        Ok(job_id) => {
                            gate = Some(
                                cairn_pr::actions::ensure_pr_artifact_writable(
                                    orch,
                                    &job_id,
                                    true,
                                    cairn_pr::actions::GatedAct::NewVersion,
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?,
                            );
                            Some(
                                cairn_core::internal::runs::batches::held::job_commit_barrier(orch, &job_id)
                                    .await,
                            )
                        }
                        Err(_) => None,
                    }
                } else {
                    None
                };
                let written = comments_artifacts::write_artifact_change(
                    orch,
                    request,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                    name.as_deref(),
                    payload,
                    matches!(mode, ChangeMode::Patch),
                    held_store.is_some(),
                    gate.as_ref(),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                *deferred_pr_sync = written.deferred_pr_sync;
                *resume_gate = written.resume_gate;
                let summary =
                    note_replaced(written.summary, replaced, index, Some(written.version));
                match barrier {
                    Some(barrier) => barrier.prefix(barrier.warn_if_held(summary)),
                    None => summary,
                }
            }
        }
        (
            CairnResource::TaskArtifact {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                name,
            },
            mode @ (ChangeMode::Create | ChangeMode::Patch),
        ) => {
            let Some(payload) = item.payload.as_ref() else {
                let place = comments_artifacts::ArtifactPlace {
                    project,
                    number: *number,
                    exec_seq: *exec_seq,
                    node: node_id,
                    task: Some(task_name),
                    name: name.as_deref(),
                };
                return Err(missing_payload(orch, index, item, place).await);
            };
            if dry_run {
                comments_artifacts::preview_artifact_change(
                    orch,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    Some(task_name),
                    name.as_deref(),
                    payload,
                    matches!(mode, ChangeMode::Patch),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                note_replaced(
                    format!(
                        "Would {} artifact {}/task/{}/{}",
                        mode_name(mode),
                        node_id,
                        task_name,
                        name.as_deref().unwrap_or("artifact")
                    ),
                    replaced,
                    index,
                    None,
                )
            } else {
                let written = comments_artifacts::write_artifact_change(
                    orch,
                    request,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    Some(task_name),
                    name.as_deref(),
                    payload,
                    matches!(mode, ChangeMode::Patch),
                    held_store.is_some(),
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                *deferred_pr_sync = written.deferred_pr_sync;
                *resume_gate = written.resume_gate;
                note_replaced(written.summary, replaced, index, Some(written.version))
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}
