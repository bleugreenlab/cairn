//! Artifact resource mutation dispatch, relocated from dispatch.rs.

use super::super::{build_failure, mode_name, payload_str};
use super::{resolution_attribution, writer, Writer};
use cairn_core::internal::mcp::handlers::comments_artifacts;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_db::turso::params;
use cairn_uri::CairnResource;

/// Refuse a confirm addressed to an artifact name the node's own job never
/// wrote.
///
/// Approval resolves the node's gate whatever name the URI carries, and a
/// blocked job with no artifact is approved by minting a checkpoint for it
/// (`confirm_latest_artifact_conn`). So confirming a name the node does not
/// hold, such as a delegated task's `return` (which lives at the task's own
/// address), would advance the DAG past a node that produced nothing under that
/// name. The name matches the way read addresses are built: the stored
/// `output_name`, else the artifact type.
async fn require_own_artifact_chain(
    orch: &Orchestrator,
    job_id: &str,
    node_id: &str,
    name: &str,
) -> Result<(), String> {
    let db = cairn_core::internal::execution::routing::owning_db_for_job(&orch.db, job_id)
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

/// The reply to a confirmation refused because the artifact is not at the
/// version its confirmer vouched for: what changed since that version as one
/// whole unified diff of the rendered text, or the whole current text when the
/// confirmer never read it (or named a version the chain does not have).
///
/// The whole text rather than an address to read: a gated artifact is a plan
/// or a report that a read returns in one result anyway, and the point of the
/// reply is that one more `confirmed:true` suffices. The reply shows the
/// current version, so it is recorded as the confirmer's read of it; a second
/// confirmation then applies unless the artifact moved again.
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

/// Payload keys that act on an artifact rather than carry its content, each
/// with what it does.
const ARTIFACT_ACTS: [(&str, &str); 3] = [
    ("confirmed", "confirms the gated artifact"),
    ("defer", "sets its pending gate aside"),
    ("action", "acts on the pull request the artifact presents"),
];

/// Payload keys of a text replacement inside an artifact field.
const TEXT_REPLACEMENT_KEYS: [&str; 4] = ["old_string", "new_string", "replace_all", "field"];

pub(super) const REPLACE_NEEDS_A_BODY: &str = "`replace` on an artifact writes its whole next version, so its payload carries the artifact's body: `{content}` for a document, `{title, content}` for a plan, `{title, body}` for a pull request, or the fields its schema declares. To change one field and keep the rest, send mode `patch`. Nothing was applied.";

const REPLACE_AS_NEW_VERSION: &str = "an artifact takes a whole new body as its next version";

/// The `create` item an artifact `replace` means, or `None` when `item` is not
/// one.
///
/// An artifact is a version chain, so a whole new body is its next version:
/// exactly what `create` on an existing output writes. `replace` is carried out
/// as that create, through the one writer. It is refused when it carries no
/// body, or carries a key that acts on the artifact (confirm, defer, a
/// pull-request action) or edits inside it (a text replacement): those are
/// `patch` acts, not content.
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

/// The `Adjusted:` line for a `replace` carried out as a create, naming the
/// version it wrote, or the next one for a preview.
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

/// `summary` with the `replace` note on the line after it when `replaced`.
fn note_replaced(summary: String, replaced: bool, index: usize, version: Option<i32>) -> String {
    if replaced {
        cairn_common::adjustment::with_summary(summary, &[replaced_note(index, version)])
    } else {
        summary
    }
}

/// `replaced` says `item` is the create an artifact `replace` was read as
/// ([`replace_as_new_version`]); its reply then says so.
///
/// `held_store` is set when the calling write holds its project's store lock;
/// a create-pr write then hands its pull-request sync back through
/// `deferred_pr_sync` instead of running it under the lock. A resume-gate
/// version comes back through `resume_gate`, for the write to park on once
/// its batch has applied.
#[allow(clippy::too_many_arguments)]
pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    held_store: Option<&cairn_core::internal::orchestrator::JjStoreGuard>,
    deferred_pr_sync: &mut Option<cairn_core::pr_data::actions::DeferredPrSync>,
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
            let payload = item.payload.as_ref().ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("mode={} requires an artifact payload", mode_name(mode)),
                )
            })?;
            let artifact_label = name.as_deref().unwrap_or("artifact");
            // A `patch` carrying the reserved `defer` key sets a pending gate
            // aside until a cause comes true, instead of editing artifact data.
            // Unlike `confirmed`, it is not checked against the version the
            // caller last read: deferring vouches for no content.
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
                    cairn_core::internal::mcp::handlers::run_context::lookup_home_uri_routed(
                        &orch.db, request,
                    )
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
                // A `patch` carrying the reserved `action` key operates on the
                // PR that this artifact's job produced (merge/close/refresh),
                // rather than editing artifact data. PR-ness is detected at
                // runtime by a merge_requests row for the job — no new URI or
                // ChangeMode. `action` and `confirmed` are mutually exclusive.
                if payload.get("confirmed").is_some() {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.action and payload.confirmed are mutually exclusive: they are two acts, so send the confirmation (payload:{confirmed:true}) and the pull-request action (payload:{action:\"...\"}) as two writes. Nothing was applied.",
                    ));
                }
                // The write preflight refuses this shape in a file batch before
                // anything applies; a caller that dispatches it directly under
                // a held store lock is refused here, before any effect.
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
                        "payload.action must be a string (merge|close|refresh|publish)",
                    )
                })?;
                if !matches!(action, "merge" | "close" | "refresh" | "publish") {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "unknown PR action '{action}'; expected merge|close|refresh|publish"
                        ),
                    ));
                }
                let precondition = cairn_core::pr_data::actions::parse_merge_precondition(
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
                let (mr_context, waited) =
                    cairn_core::pr_data::actions::resolve_artifact_pr_context(
                        &db, &job_id, !dry_run,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                // Merge/close/refresh through the PR's durable producing job id
                // (`merge_requests.job_id`). A build recipe opens the child PR via
                // a `pr` action_run, but the persisted owner is the builder job;
                // PR action-run completion resolves through parent_job_id. Shadow
                // to keep the arms below.
                let job_id = mr_context.job_id;
                // A refusal because GitHub could not be reached stays a
                // refusal; it opens with the typed sentence, and the calling
                // node is told once when GitHub next answers.
                let forge_refusal = |error: String| {
                    let job_id = job_id.clone();
                    async move {
                        let caller = match writer(orch, request).await {
                            Ok(Writer::Run { job_id, .. }) => Some(job_id),
                            Ok(Writer::Operator) | Err(_) => None,
                        };
                        cairn_core::pr_data::actions::forge_wait::refused_for_unreachable_forge(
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
                            match cairn_core::pr_data::actions::merge_pr_for_job_preserving_run(
                                orch,
                                &job_id,
                                method,
                                resolution_attribution(orch, request).await,
                                precondition,
                                request.run_id.as_deref(),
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
                    "close" => {
                        if dry_run {
                            cairn_core::pr_data::actions::close_preview(
                                cairn_core::pr_data::actions::assess_close(orch, &job_id).await,
                                &format!("{node_id}/{artifact_label}"),
                            )
                        } else {
                            cairn_core::pr_data::actions::close_pr_for_job(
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
                                cairn_core::internal::mcp::handlers::run::held::job_commit_barrier(
                                    orch, &job_id,
                                )
                                .await;
                            let cache = match cairn_core::pr_data::actions::refresh_pr_for_job(
                                orch, &job_id,
                            )
                            .await
                            {
                                Ok(cache) => cache,
                                Err(error) => {
                                    return Err(action_failure(
                                        barrier.prefix(forge_refusal(error).await),
                                    ))
                                }
                            };
                            barrier.prefix(format!(
                                "Refreshed {} for {node_id}/{artifact_label}",
                                cairn_core::pr_data::publication::refreshed_summary(&cache)
                            ))
                        }
                    }
                    "publish" => {
                        if dry_run {
                            format!("Would publish the PR branch for {node_id}/{artifact_label}")
                        } else {
                            match cairn_core::pr_data::actions::publish_pr_branch_for_job(
                                orch, &job_id,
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
                    other => {
                        return Err(build_failure(
                            index,
                            item,
                            format!(
                                "unknown PR action '{other}'; expected merge|close|refresh|publish"
                            ),
                        ))
                    }
                };
                match waited {
                    Some(note) => format!("{note}\n{action_summary}"),
                    None => action_summary,
                }
            } else if matches!(mode, ChangeMode::Patch) && payload.get("confirmed").is_some() {
                // A `patch` carrying the reserved `confirmed` key resolves the
                // user gate (confirm the latest artifact + advance the DAG)
                // instead of editing artifact data. `confirmed` is a column,
                // never a real artifact schema field, so treating it as
                // reserved can't collide with a data edit.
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
                // The confirmer is the run this request authenticated as. A
                // resource write never carries operator authority: the
                // operator confirms through the `approve_job` invoke.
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
                    // The addressed chain rides into the confirmation itself,
                    // which holds the gated head to it through the confirming
                    // write: a gate that moved to another chain since the check
                    // above is not confirmed in its place.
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
                // Saving the PR artifact is a commit barrier on the branch it
                // presents: a commit an earlier batch sealed but could not
                // publish lands before the PR is opened or re-synced from it.
                // A write holding its store lock has already drained its
                // branch's held work under that lock and pushes the branch after
                // releasing it; the barrier's own push would need the lock.
                //
                // Before the barrier, the seal: a resolved pull request's record
                // takes no new version, and one the record calls open is read
                // live first. Under the store lock no network call may run, so
                // `write_artifact_change` checks the recorded state there and
                // the deferred sync reads GitHub after the lock is released.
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
                                cairn_core::pr_data::actions::ensure_pr_artifact_writable(
                                    orch,
                                    &job_id,
                                    true,
                                    cairn_core::pr_data::actions::GatedAct::NewVersion,
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?,
                            );
                            Some(
                                cairn_core::internal::mcp::handlers::run::held::job_commit_barrier(orch, &job_id)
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
            let payload = item.payload.as_ref().ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("mode={} requires an artifact payload", mode_name(mode)),
                )
            })?;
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
