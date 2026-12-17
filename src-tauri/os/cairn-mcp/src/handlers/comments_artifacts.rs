//! Implementation-related MCP handlers.
//!
//! Handles: add_comment, and artifact writes/patches submitted through the
//! `write` verb (the replacement for the deleted dynamic `return` tool).

use cairn_common::adjustment::Adjustment;
use cairn_core::artifacts::contract::{
    resolve_artifact_contract, AddressedArtifact, ResolvedArtifactContract,
};
#[cfg(test)]
use cairn_core::artifacts::writes::{
    drop_inherited_undeclared_keys, reject_undeclared_artifact_keys, validate_against_schema,
};
use cairn_core::artifacts::writes::{
    enforce_artifact_schema, load_latest_artifact, store_artifact_version,
};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::inference_generate::profile as inference_profile;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::text_edits::text_replacement::{
    FieldNoun, FieldSearch, FieldsEdited, TextReplacement,
};
use cairn_core::models::ConfirmPolicy;

// ============================================================================
// Handlers
// ============================================================================

/// A thread session's own artifact is refused before anything resolves or
/// mints its job: a thread keeps no artifacts. Its sub-agent tasks keep their
/// ordinary return artifacts.
fn refuse_thread_session_artifact(
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
) -> Result<(), String> {
    match (
        cairn_uri::NodeAddress::new(number, exec_seq, node_name),
        task_name,
    ) {
        (cairn_uri::NodeAddress::Thread { .. }, None) => {
            Err(cairn_core::threads::thread_artifact_refusal(artifact_name))
        }
        _ => Ok(()),
    }
}

/// The object a create or patch would store: the submitted payload merged over
/// the latest version (`latest`), before durable-content normalization.
fn compose_artifact_payload(
    latest: Option<&serde_json::Value>,
    payload: &serde_json::Value,
    is_patch: bool,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Value, String> {
    match (is_patch, latest) {
        (true, Some(base)) => apply_artifact_patch(base.clone(), payload, adjustments),
        (true, None) if TextReplacement::requested(payload) => {
            Err("Artifact text replacement patch requires an existing artifact to edit".to_string())
        }
        // create, or field-merge patch with no prior artifact — the payload stands alone.
        _ => Ok(payload.clone()),
    }
}

/// Check a node/task artifact write against its contract without performing it,
/// for `preview:true`.
///
/// A preview that answers "would patch" for a write the real path refuses is
/// worse than no preview: it becomes the evidence an agent cites for believing
/// its write is well-formed. This runs the same contract resolution, retired-key
/// guard, merge, and schema check as [`write_artifact_change`] and none of its
/// side effects: the job resolves read-only, legacy collections are not
/// imported, and durable content is not stored.
#[allow(clippy::too_many_arguments)]
pub async fn preview_artifact_change(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
    payload: &serde_json::Value,
    is_patch: bool,
) -> Result<(), String> {
    refuse_generic_page(artifact_name)?;
    refuse_thread_session_artifact(number, exec_seq, node_name, task_name, artifact_name)?;
    let db = orch.db.for_project(project_key).await;
    let job_id =
        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
            &db,
            project_key,
            number,
            exec_seq,
            node_name,
            task_name,
        )
        .await?;
    let contract = resolve_artifact_contract(orch, &job_id, task_name, artifact_name).await;
    let (artifact_type, output_name) = artifact_identity(&contract, artifact_name)?;
    if is_create_pr_identity(artifact_name, &output_name, &artifact_type) {
        cairn_pr::actions::ensure_pr_artifact_writable(
            orch,
            &job_id,
            false,
            cairn_pr::actions::GatedAct::NewVersion,
        )
        .await?;
    }
    let latest = load_latest_artifact(orch, &job_id, &output_name).await;
    let mut effective_payload = compose_artifact_payload(
        latest.as_ref().map(|(base, _)| base),
        payload,
        is_patch,
        &mut Vec::new(),
    )?;
    enforce_artifact_schema(
        orch,
        contract.validation_schema.as_ref(),
        payload,
        is_patch,
        &mut effective_payload,
    )
}

/// What [`write_artifact_change`] stored: its reply, the version it wrote, and
/// a create-pr sync deferred past the caller's store lock.
pub struct ArtifactWritten {
    pub summary: String,
    pub version: i32,
    pub deferred_pr_sync: Option<cairn_pr::actions::DeferredPrSync>,
    /// A resume-gate version this write stored: the calling `write` parks on
    /// its gate owner's answer once the batch has applied.
    pub resume_gate: Option<cairn_core::internal::execution::gates::resume_gate::ResumeGateWrite>,
}

/// Store (or patch) a node/task artifact submitted through the `write` verb.
///
/// ## Lifecycle design
///
/// This replaces the dynamic `return` tool. The schema is resolved and validated
/// server-side; `confirmed` is set from the producing node's declared
/// `confirm_policy` (`auto` -> confirmed, `user` -> unconfirmed); and the job is
/// recomputed so its status re-derives (Complete, or Blocked under `user`
/// policy). A fresh `create` of the declared output artifact arms the producing
/// run for a boundary interrupt after the tool result reaches native history.
///
/// `is_patch` merges the payload over the latest artifact (validating the full
/// merged object); `create` stores the payload as-is.
///
/// `defer_pr_sync` is set when the calling write holds its project's store
/// lock. A create-pr version's pull-request sync is network I/O, so it is then
/// not run here: the stored version comes back as a [`DeferredPrSync`] for the
/// write to complete after it releases the lock.
///
/// `pr_gate` is what the caller's own live read through
/// [`cairn_pr::actions::ensure_pr_artifact_writable`] established for
/// this write (the `write` dispatch reads it, before its commit barrier, for a
/// write addressed to `create-pr`). Without it a create-pr write outside the
/// store lock reads GitHub here, so a write that only resolves to create-pr
/// (the generic `/artifact` alias) is held to the same live read before its
/// prose is synced. When GitHub could not be reached the version is stored and
/// its publication held ([`cairn_pr::actions::forge_wait`]).
#[allow(clippy::too_many_arguments)]
pub async fn write_artifact_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
    payload: &serde_json::Value,
    is_patch: bool,
    defer_pr_sync: bool,
    pr_gate: Option<&cairn_pr::actions::PrGate>,
) -> Result<ArtifactWritten, String> {
    let services = &orch.services;
    refuse_thread_session_artifact(number, exec_seq, node_name, task_name, artifact_name)?;
    // Resolve the project's owning database (a team project's jobs/artifacts live
    // wholly in its synced replica). The agent writing the artifact runs on the
    // member's machine where that replica is open; if it is not, the job lookup
    // below finds no row and the write errors rather than landing in private.
    let db = orch.db.for_project(project_key).await;

    // 1. Resolve the owning job from the URI coordinates.
    let job_id = cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
        &db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await?;

    // 2. Resolve the terminal (context-out) contract and the ctx-self living-doc
    //    targets from the execution snapshot, then route the write by the
    //    addressed name.
    let contract = resolve_artifact_contract(orch, &job_id, task_name, artifact_name).await;
    let policy = contract.confirm_policy;

    // The addressed name (`cairn:~/<name>`) is the artifact's identity and the
    // key of its version chain. The resolved contract type drives the
    // `artifact_type` column and is the fallback identity when the caller used
    // the generic `/artifact` alias (`artifact_name` is `None`). Resolving once
    // keeps the patch-base load and the store on the same `(job_id, output_name)`
    // chain. For a single-artifact node the addressed name equals the resolved
    // type, so identity is unchanged.
    let (artifact_type, output_name) = artifact_identity(&contract, artifact_name)?;
    refuse_generic_page(Some(&artifact_type))?;

    // A profile generation's profile is Cairn's to write, rendered from its
    // passing trial; the agent's `{}` only asks for it, and every rendering
    // is a whole new version. The write holds the profile turn from rendering
    // through binding, so it never lands beside a confirmation.
    let _profile_turn = if output_name == inference_profile::PROFILE_ARTIFACT {
        Some(inference_profile::profile_turn().await)
    } else {
        None
    };
    let profile_render = if output_name == inference_profile::PROFILE_ARTIFACT {
        inference_profile::render_for_write(orch, &job_id, payload).await?
    } else {
        None
    };
    let (payload, is_patch) = match &profile_render {
        Some((rendered, _)) => (rendered, false),
        None => (payload, is_patch),
    };

    // Only a fresh create of the terminal (context-out) artifact arms the boundary
    // interrupt; a ctx-self write never does, and neither does a delivery
    // producer's publication, which opens its PR mid-session.
    let should_arm_terminal_interrupt = !contract.is_ctx_self()
        && !contract.delivery
        && should_arm_output_artifact_interrupt(
            is_patch,
            artifact_name,
            contract.terminal_name.as_deref(),
            contract.terminal_has_schema,
        );

    // A `patch` resolves against the latest artifact's data; a `create`
    // replaces. Validation and storage operate on the full resulting object so a
    // partial patch (e.g. `{content}` against a plan) can't drop required fields
    // like `title`. File-style text replacement payloads are operations over a
    // prose field, not metadata to store on the artifact.
    let latest = load_latest_artifact(orch, &job_id, &output_name).await;
    let prior_confirmed = latest.as_ref().map(|(_, confirmed)| *confirmed);

    let mut adjustments = Vec::new();
    let mut effective_payload = compose_artifact_payload(
        latest.as_ref().map(|(base, _)| base),
        payload,
        is_patch,
        &mut adjustments,
    )?;
    cairn_core::internal::durable_content::normalize_json(
        orch,
        request,
        project_key,
        &mut effective_payload,
    )
    .await?;
    enforce_artifact_schema(
        orch,
        contract.validation_schema.as_ref(),
        payload,
        is_patch,
        &mut effective_payload,
    )?;

    // 3. On a terminal chain, confirmation is a one-shot job-progress trigger,
    //    not a per-version gate. A fresh create sets it from the node's policy
    //    (auto -> confirmed, user -> awaits the human). A patch is a pure edit:
    //    it never re-arms the gate. Once any version is confirmed, later writes
    //    keep it confirmed; a patch before confirmation inherits the
    //    still-unconfirmed state (so the request-changes revision stays Blocked
    //    until the human confirms). A resume gate is the opposite: every write
    //    is a new request, so every version waits for its own confirmation.
    let resume_gate = contract.is_resume_gate();
    let confirmed = resolve_confirmed(is_patch, prior_confirmed, policy, resume_gate);

    // Before storing a create-pr artifact version: sweep any unsealed work onto the
    // branch, refuse an empty-delta (+0/-0) PR, and strictly publish the current
    // bookmark. Keyed on the written artifact's own name/type, the same signal
    // `create_pr_artifact_details` syncs on, so a ctx-self write under a create-pr
    // terminal never triggers it. The reserved `action:` merge/close/refresh paths
    // return earlier and never reach here.
    let is_create_pr_write = is_create_pr_identity(artifact_name, &output_name, &artifact_type);
    let mut forge_unreachable = None;
    if is_create_pr_write {
        // The writer, not the job addressed: paced work never publishes.
        cairn_core::execution::pacing::refuse_paced_actor(orch, request.run_id.as_deref()).await?;
        // GitHub is read once per write: here, unless the caller already read
        // it or the write holds the store lock (where no network call may run,
        // and the deferred sync reads it after the lock is released). The
        // recorded seal is checked either way, at no network cost.
        let gate = cairn_pr::actions::ensure_pr_artifact_writable(
            orch,
            &job_id,
            !defer_pr_sync && pr_gate.is_none(),
            cairn_pr::actions::GatedAct::NewVersion,
        )
        .await?;
        if let Some(cairn_pr::actions::PrGate::Unreachable(unreachable)) =
            pr_gate.cloned().or(Some(gate))
        {
            forge_unreachable = Some(unreachable);
        }
        let job = cairn_core::internal::jobs::queries::get_job(&db, &job_id)
            .await
            .map_err(|e| {
                format!(
                    "create-pr artifact was not written: this job could not be loaded ({e}). \
                     Retry, and report it if that persists."
                )
            })?;
        let _branch = job
            .branch
            .as_deref()
            .filter(|branch| !branch.trim().is_empty())
            .ok_or_else(|| {
                format!(
                    "create-pr artifact was not written: job `{job_id}` has no branch to open a pull request from"
                )
            })?;
        // File mutations have already advanced the runner-owned logical head via
        // CAS. PR synchronization below publishes that durable branch; there is
        // no working copy to sweep or inspect here.
    }

    let data_json = serde_json::to_string(&effective_payload)
        .map_err(|e| format!("Failed to serialize artifact: {e}"))?;
    // An auto-confirmed handoff of the terminal artifact is its confirmation:
    // on a report-ending recipe it resolves the issue done. Only a fresh create
    // is a handoff; a living document or an undeclared name never is.
    let report_handoff = confirmed
        && !is_patch
        && contract.addressed == AddressedArtifact::Terminal
        && matches!(policy, ConfirmPolicy::Auto);
    let written_by_job_id = writing_agent_job(orch, request).await;
    // A resume gate's wait lands before its version is published, so the
    // version is answerable the moment anyone can see it, and a competing write
    // is refused here with nothing stored.
    let admitted = if resume_gate {
        let gate_uri = match task_name {
            Some(task) => cairn_uri::build_task_artifact_uri_named(
                project_key,
                number,
                exec_seq,
                node_name,
                task,
                Some(output_name.as_str()),
            ),
            None => cairn_uri::build_node_artifact_uri_named(
                project_key,
                number,
                exec_seq,
                node_name,
                Some(output_name.as_str()),
            ),
        };
        Some(
            cairn_core::internal::execution::gates::resume_gate::admit(
                orch,
                request,
                &job_id,
                &output_name,
                &gate_uri,
            )
            .await?,
        )
    } else {
        None
    };
    let stored = match store_artifact_version(
        orch,
        &job_id,
        &artifact_type,
        &output_name,
        data_json,
        confirmed,
        report_handoff,
        written_by_job_id.as_deref(),
        resume_gate,
        defer_pr_sync,
    )
    .await
    {
        Ok(stored) => stored,
        Err(error) => {
            if let Some(admitted) = admitted {
                admitted.fail(orch, error.clone());
            }
            return Err(error);
        }
    };
    if let Some(admitted) = admitted {
        if admitted.version() != i64::from(stored.version) {
            log::warn!(
                "resume gate {output_name} of job {job_id} parked on v{} but stored v{}",
                admitted.version(),
                stored.version
            );
        }
        admitted.start(orch);
    }
    if let Some((_, binding)) = &profile_render {
        inference_profile::bind(orch, binding, &stored.artifact_id).await?;
    }

    // A PR-artifact create or refresh is the handoff: it arms one wave of the
    // handoff-cadence suites at the job's head now. Off the write's path, so
    // the write never waits on head resolution or filing. A submission-gated
    // job's wave is filed by its submission instead, at the exact head Cairn
    // observed published.
    let submission_gated = match cairn_core::internal::execution::routing::owning_db_for_job(
        &orch.db, &job_id,
    )
    .await
    {
        Ok(db) => cairn_db::storage::pr_submissions::job_is_gated(&db, &job_id)
            .await
            .unwrap_or(false),
        Err(_) => false,
    };
    if is_create_pr_write && !submission_gated {
        let (orch, job_id) = (orch.clone(), job_id.clone());
        cairn_common::task::spawn(async move {
            match cairn_core::internal::execution::checks::handoff::arm_on_pr_artifact(
                &orch, &job_id,
            )
            .await
            {
                Ok(armed) => log::info!("handoff checks for job {job_id}: {}", armed.summary()),
                Err(error) => log::warn!("handoff checks for job {job_id}: {error}"),
            }
        });
    }

    let mut deferred_pr_sync = None;
    let mut held_publication = None;
    let mut submission_outcome = None;
    let synced_pr_metadata = if let Some((title, body)) = create_pr_artifact_details(
        &effective_payload,
        artifact_name,
        stored.output_name.as_deref(),
        &stored.artifact_type,
    ) {
        if let Some(unreachable) = &forge_unreachable {
            held_publication = Some(
                cairn_pr::actions::forge_wait::hold_prose_for_job(
                    orch,
                    &job_id,
                    &stored.artifact_id,
                    stored.version,
                    unreachable,
                )
                .await?,
            );
            false
        } else if defer_pr_sync {
            deferred_pr_sync = Some(cairn_pr::actions::DeferredPrSync {
                job_id: job_id.clone(),
                output_name: stored
                    .output_name
                    .clone()
                    .unwrap_or_else(|| output_name.clone()),
                artifact_id: stored.artifact_id.clone(),
                version: stored.version,
            });
            false
        } else {
            match cairn_pr::actions::sync_create_pr_artifact_for_job(
                orch,
                &job_id,
                &stored.artifact_id,
                &title,
                body.as_deref(),
            )
            .await
            {
                Ok(outcome) => {
                    // This version reached GitHub: an older held one is moot.
                    let synced = outcome.is_some();
                    if synced {
                        cairn_pr::actions::forge_wait::clear_prose_hold_through(
                            orch,
                            &job_id,
                            stored.version,
                        )
                        .await;
                    }
                    submission_outcome = outcome;
                    synced
                }
                // GitHub answered the gate but not the push or the edit: the
                // version is stored either way, so it is held like one written
                // while GitHub was unreachable from the start.
                Err(error) => {
                    match cairn_core::github::reachability::ForgeUnreachable::from_command_failure(
                        &error,
                    ) {
                        Some(unreachable) => {
                            held_publication = Some(
                                cairn_pr::actions::forge_wait::hold_prose_for_job(
                                    orch,
                                    &job_id,
                                    &stored.artifact_id,
                                    stored.version,
                                    &unreachable,
                                )
                                .await?,
                            );
                            false
                        }
                        None => return Err(error),
                    }
                }
            }
        }
    } else {
        false
    };

    log::info!(
        "Artifact written via change: id={}, job_id={}, type={}, version={}, confirmed={}, synced_pr_metadata={}",
        stored.artifact_id,
        job_id,
        stored.artifact_type,
        stored.version,
        confirmed,
        synced_pr_metadata
    );

    let artifact = cairn_core::models::Artifact {
        id: stored.artifact_id.clone(),
        job_id: Some(job_id.clone()),
        artifact_type: stored.artifact_type.clone(),
        schema_version: 1,
        data: effective_payload.clone(),
        version: stored.version,
        parent_version_id: stored.parent_version_id.clone(),
        output_name: stored.output_name.clone(),
        created_at: stored.created_at as i64,
        updated_at: stored.updated_at as i64,
        seen_at: None,
        confirmed,
    };
    let artifact_db =
        cairn_core::internal::execution::routing::owning_db_for_job(&orch.db, &job_id)
            .await
            .map_err(|e| e.to_string())?;
    orch.notifier.artifact(&artifact_db, &artifact).await;

    let _ = services.emitter.emit(
        "artifact-submitted",
        serde_json::json!({
            "artifact_id": stored.artifact_id,
            "job_id": job_id,
            "artifact_type": stored.artifact_type,
            "version": stored.version,
        }),
    );

    // Build the canonical artifact URI and embed its prose for corpus recall.
    //
    // An artifact lives at its producing job's home plus the addressed name, so
    // deriving it from the one canonical home resolution keeps every owner shape
    // right without a per-shape builder here. A thread reached this through the
    // internal `(0, 0, name)` node coordinate, which rebuilt as the unaddressable
    // `cairn://p/KEY/0/0/{thread}/<name>` and taught agents a URI that does not
    // resolve.
    //
    // The name is the one the artifact is stored under, which is also what
    // the resource sweep re-embeds it at (`embeddings::resources`): a write
    // through the generic `/artifact` alias is stored under its type.
    let artifact_uri = match cairn_core::internal::embeddings::resources::artifact_embed_uri(
        &db,
        &job_id,
        stored.output_name.as_deref(),
        &stored.artifact_type,
    )
    .await
    {
        Ok(Some(uri)) => uri,
        _ if task_name.is_some() => cairn_uri::build_task_artifact_uri_named(
            project_key,
            number,
            exec_seq,
            node_name,
            task_name.unwrap_or_default(),
            artifact_name,
        ),
        _ => cairn_uri::build_node_artifact_uri_named(
            project_key,
            number,
            exec_seq,
            node_name,
            artifact_name,
        ),
    };
    let text = cairn_core::internal::embeddings::resources::artifact_text(
        &stored.artifact_type,
        &effective_payload,
    );
    orch.enqueue_resource_embed(&artifact_uri, text);

    // 4. Typed attention emit: the artifact landing IS the actionable fact, so
    //    emit BEFORE the recompute. If recompute moves the issue to terminal
    //    and fires its own `Resolved` event, a watcher that returns on the
    //    first match still gets the artifact metadata first — the resolution
    //    is the downstream consequence, not the user-facing fact. The dedupe
    //    cache prevents the recompute's Resolved from drowning out the
    //    artifact write for the same issue within the dedupe window.
    if let Ok((issue_id, issue_ctx)) =
        cairn_core::internal::orchestrator::attention::lookup_issue_for_attention_by_key(
            &db,
            project_key,
            number,
        )
        .await
    {
        let title = effective_payload
            .get("title")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let summary = effective_payload
            .get("summary")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let output_name = artifact_name.unwrap_or("document").to_string();
        orch.emit_attention_event(cairn_core::internal::orchestrator::AttentionEvent {
            issue_id,
            issue_uri: issue_ctx.issue_uri(),
            fact: cairn_core::internal::orchestrator::AttentionFact::ArtifactWritten {
                detail_uri: artifact_uri.clone(),
                content: cairn_core::internal::orchestrator::attention::ArtifactSummary {
                    output_name,
                    version: stored.version,
                    confirmed,
                    title,
                    summary,
                    artifact_type: stored.artifact_type.clone(),
                },
            },
            attention: issue_ctx.attention,
            status: issue_ctx.status,
            updated_at: issue_ctx.updated_at,
            route_provenance: None,
        });
    }

    // 5. Recompute the job so its status re-derives. Runs after the typed emit
    //    so the artifact's content reaches the watcher before any downstream
    //    Resolved.
    if let Err(e) = cairn_core::internal::execution::advancement::recompute_job(orch, &job_id) {
        log::warn!("recompute_job after artifact write failed for {job_id}: {e}");
    }

    // A revised terminal handoff can unblock a failed PR publication even when
    // the producing job was already Complete, so no status transition occurred.
    // Living documents never advance the DAG. Both create and patch are inputs.
    if !contract.is_ctx_self() {
        let job = cairn_core::internal::jobs::queries::get_job(&db, &job_id)
            .await
            .map_err(|error| format!("Failed to load artifact producer: {error}"))?;
        if let (Some(execution_id), Some(_)) =
            (job.execution_id.as_deref(), job.recipe_node_id.as_deref())
        {
            cairn_core::internal::workflow_host::runtime(orch)
                .enqueue_advance(execution_id)
                .await?;
        }
    }

    // A job launched with an earlier version of this artifact hears about the
    // new one. The write stays a pure edit: nothing is re-gated or restarted.
    if let Some(name) = stored.output_name.as_deref() {
        cairn_core::internal::execution::artifact_revisions::schedule_after_write(
            orch,
            &db,
            &job_id,
            name,
            request.run_id.as_deref(),
        )
        .await;
    }

    // A workflow script has no turn to end: its exit is its boundary, and its
    // supervisor reads success from the stored artifact itself.
    let should_arm_terminal_interrupt = should_arm_terminal_interrupt
        && !cairn_core::internal::execution::jobs::is_workflow_job(&db, &job_id)
            .await
            .unwrap_or(false);
    if should_arm_terminal_interrupt {
        arm_terminal_interrupt_for_job(orch, &job_id);
    }

    let verb = if is_patch { "patched" } else { "wrote" };
    let publication = if contract.delivery && is_create_pr_write {
        // What this write submitted. A deferred sync reports its own outcome
        // once it runs, and a held one says when it retries; a write before
        // the PR opens is submitted by the PR step that opens it.
        let submission_line = if !submission_gated {
            None
        } else if let Some(outcome) = &submission_outcome {
            outcome.reply_line()
        } else if deferred_pr_sync.is_some() || held_publication.is_some() {
            None
        } else {
            cairn_core::merge_requests::submission::SubmitOutcome::NoMergeRequest.reply_line()
        };
        publication_suffix(orch, &job_id, &stored.artifact_id, submission_line).await
    } else {
        String::new()
    };
    let summary = format!(
        "Artifact {} ({}, type: {}, version {}){}{}{}{}{}",
        verb,
        artifact_uri,
        stored.artifact_type,
        stored.version,
        if confirmed {
            ""
        } else if resume_gate {
            " — awaiting your gate owner's confirmation; this call waits for the answer"
        } else {
            " — awaiting user confirmation"
        },
        if synced_pr_metadata {
            " — synced PR title/body"
        } else {
            ""
        },
        if deferred_pr_sync.is_some() {
            format!(" — {}", cairn_pr::actions::DEFERRED_PR_SYNC_PENDING)
        } else if let Some(held) = &held_publication {
            format!("\n{held}")
        } else {
            String::new()
        },
        terminal_handoff_suffix(should_arm_terminal_interrupt),
        publication
    );
    let resume_gate =
        resume_gate.then(
            || cairn_core::internal::execution::gates::resume_gate::ResumeGateWrite {
                job_id: job_id.clone(),
                output_name: stored
                    .output_name
                    .clone()
                    .unwrap_or_else(|| output_name.clone()),
                version: stored.version.into(),
                artifact_uri: artifact_uri.clone(),
            },
        );
    Ok(ArtifactWritten {
        summary: cairn_common::adjustment::with_summary(summary, &adjustments),
        version: stored.version,
        deferred_pr_sync,
        resume_gate,
    })
}

/// Resolve a written artifact version's `confirmed` flag. Confirmation is a
/// one-shot job-progress trigger, not a per-version gate:
/// - once any version is confirmed, later writes keep it confirmed;
/// - a patch before confirmation inherits the unconfirmed state (a
///   request-changes revision stays Blocked until the human confirms);
/// - a fresh create with no prior (or an unconfirmed prior) takes the node's
///   policy (`auto` -> confirmed, `user` -> awaits the human).
fn resolve_confirmed(
    is_patch: bool,
    prior_confirmed: Option<bool>,
    policy: ConfirmPolicy,
    resume_gate: bool,
) -> bool {
    if resume_gate {
        return false;
    }
    match (is_patch, prior_confirmed) {
        (_, Some(true)) => true,
        (true, Some(false)) => false,
        _ => matches!(policy, ConfirmPolicy::Auto),
    }
}

fn terminal_handoff_suffix(should_arm_terminal_interrupt: bool) -> &'static str {
    if should_arm_terminal_interrupt {
        " — applied; this turn now ends for review (an intentional handoff by Cairn — any interruption notice that follows is the turn boundary, not a user abort)"
    } else {
        ""
    }
}

/// What a delivery producer's `create-pr` write did, for its reply: the head
/// it names, and that the turn goes on. The PR opens from this version through
/// the recipe's PR node (or the existing PR is updated in place); the review
/// and the filer's notice follow from that, so the agent needs no second act.
async fn publication_suffix(
    orch: &Orchestrator,
    job_id: &str,
    artifact_id: &str,
    submission_line: Option<String>,
) -> String {
    let db = cairn_core::internal::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok();
    let (branch, captured, open_pr) = match &db {
        Some(db) => (
            cairn_core::internal::jobs::queries::get_job(db, job_id)
                .await
                .ok()
                .and_then(|job| job.branch),
            db.query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE id = ?1",
                (artifact_id.to_string(),),
            )
            .await
            .ok()
            .flatten(),
            db.query_opt_text(
                "SELECT COALESCE(github_pr_url, source_branch) FROM merge_requests
                 WHERE job_id = ?1 AND status = 'open'
                 ORDER BY opened_at DESC LIMIT 1",
                (job_id.to_string(),),
            )
            .await
            .ok()
            .flatten(),
        ),
        None => (None, None, None),
    };
    let head = captured
        .map(|sha| format!(" at `{}`", &sha[..sha.len().min(12)]))
        .unwrap_or_default();
    let branch = branch
        .map(|branch| format!(" from `{branch}`{head}"))
        .unwrap_or(head);
    let pr = match open_pr {
        Some(url) => format!("updates the open PR ({url}) in place"),
        None => "opens your PR through this recipe's PR step; `cairn:~` shows it once it is open"
            .to_string(),
    };
    let submitted = submission_line
        .map(|line| format!(" {line}"))
        .unwrap_or_default();
    format!(
        "\nPublication requested{branch}: this {pr}.{submitted} Your turn and session go on: keep working, or end the turn to wait for review and check feedback, which wakes this same session. Write `create-pr` again only when the committed head or the PR prose changes."
    )
}

fn output_artifact_name_matches(artifact_name: Option<&str>, required_name: Option<&str>) -> bool {
    match required_name {
        Some(required) => artifact_name.unwrap_or("document") == required,
        // Mirror recompute's unnamed-contract fallback: any artifact can satisfy
        // an output contract only when there is a schema but no required name.
        None => true,
    }
}

fn should_arm_output_artifact_interrupt(
    is_patch: bool,
    artifact_name: Option<&str>,
    required_name: Option<&str>,
    has_output_contract: bool,
) -> bool {
    has_output_contract && !is_patch && output_artifact_name_matches(artifact_name, required_name)
}

/// Whether a write's stored identity is a create-pr artifact: by the addressed
/// name, or, through the generic `/artifact` alias, by the name it resolved to.
fn is_create_pr_identity(
    artifact_name: Option<&str>,
    output_name: &str,
    artifact_type: &str,
) -> bool {
    artifact_name == Some("create-pr") || output_name == "create-pr" || artifact_type == "create-pr"
}

fn create_pr_artifact_details(
    payload: &serde_json::Value,
    artifact_name: Option<&str>,
    stored_output_name: Option<&str>,
    stored_artifact_type: &str,
) -> Option<(String, Option<String>)> {
    // Keyed on the written artifact's OWN name/type, never on the terminal
    // contract name: a ctx-self write under a create-pr-terminal node must not
    // sync the PR.
    let is_create_pr = artifact_name == Some("create-pr")
        || stored_output_name == Some("create-pr")
        || stored_artifact_type == "create-pr";
    if !is_create_pr {
        return None;
    }

    let title = payload.get("title")?.as_str()?.to_string();
    let body = payload
        .get("body")
        .and_then(|value| value.as_str())
        .map(str::to_string);
    Some((title, body))
}

fn active_run_id_for_job(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let Ok(processes) = orch.process_state.processes.lock() else {
        return None;
    };
    let run_id = processes
        .iter()
        .find(|(_, process)| process.job_id.as_deref() == Some(job_id))
        .map(|(run_id, _)| run_id.clone());
    run_id
}

fn arm_terminal_interrupt_for_job(orch: &Orchestrator, job_id: &str) {
    let run_id = active_run_id_for_job(orch, job_id);

    if let Some(run_id) = run_id {
        if !cairn_core::internal::backends::stdin::arm_terminal_handoff(
            &orch.process_state,
            &run_id,
        ) {
            log::warn!(
                "Failed to arm terminal interrupt for output artifact job {} run {}",
                job_id,
                run_id
            );
        }
    } else {
        log::warn!(
            "No active run found to arm terminal interrupt for output artifact job {}",
            job_id
        );
    }
}

/// Apply a structured artifact patch.
///
/// Supported patch forms:
/// - field merge patch: shallow merge artifact fields over the prior object;
/// - text replacement patch: `{old_string,new_string,replace_all?,field?}` edits
///   an existing top-level string field: `field`, else `content` or `body`
///   when it contains old_string, else the one other string field that does
///   (reported in `adjustments`).
fn apply_artifact_patch(
    base: serde_json::Value,
    patch: &serde_json::Value,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Value, String> {
    if let Some(edit) = TextReplacement::from_payload(patch)? {
        apply_artifact_text_replacement(base, patch, edit, adjustments)
    } else {
        Ok(merge_artifact_payload(base, patch))
    }
}

fn apply_artifact_text_replacement(
    base: serde_json::Value,
    patch: &serde_json::Value,
    edit: TextReplacement<'_>,
    adjustments: &mut Vec<Adjustment>,
) -> Result<serde_json::Value, String> {
    let mut base_obj = base.as_object().cloned().ok_or_else(|| {
        "Artifact text replacement patch requires an existing object artifact".to_string()
    })?;
    let patch_obj = patch
        .as_object()
        .ok_or_else(|| "Artifact text replacement patch payload must be an object".to_string())?;

    reject_mixed_artifact_text_patch_keys(patch_obj)?;

    let edits = match patch_obj.get("field") {
        Some(field) => {
            let field = field.as_str().ok_or_else(|| {
                "Artifact text replacement field selector must be a string".to_string()
            })?;
            let current = base_obj
                .get(field)
                .and_then(|value| value.as_str())
                .ok_or_else(|| {
                    format!("Artifact text replacement field `{field}` is missing or not a string")
                })?;
            vec![(field.to_string(), edit.apply(current)?)]
        }
        None => {
            let edited = choose_artifact_text_fields(&base_obj, edit)?;
            adjustments.extend(edited.adjustment);
            edited
                .fields
                .into_iter()
                .map(|field| (field.name, field.replaced))
                .collect()
        }
    };
    for (field, updated) in edits {
        base_obj.insert(field, serde_json::Value::String(updated));
    }
    Ok(serde_json::Value::Object(base_obj))
}

fn reject_mixed_artifact_text_patch_keys(
    patch_obj: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    const HELPER_KEYS: &[&str] = &["old_string", "new_string", "replace_all", "field"];
    let extra_keys: Vec<&str> = patch_obj
        .keys()
        .map(String::as_str)
        .filter(|key| !HELPER_KEYS.contains(key))
        .collect();
    if extra_keys.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Artifact text replacement patch cannot be mixed with artifact field updates ({}) because those fields would be ambiguous; submit a separate field merge patch",
            extra_keys.join(", ")
        ))
    }
}

/// Apply a text replacement that names no `field` to the artifact fields it
/// means, among its top-level string fields. The prose field (`content`, else
/// `body`) is the default and takes the edit whenever it contains old_string;
/// otherwise the one other string field that does, or under `replace_all`
/// every one that does.
fn choose_artifact_text_fields(
    base_obj: &serde_json::Map<String, serde_json::Value>,
    edit: TextReplacement<'_>,
) -> Result<FieldsEdited, String> {
    let text = |name: &str| base_obj.get(name).and_then(|value| value.as_str());
    let default = ["content", "body"]
        .into_iter()
        .find(|candidate| text(candidate).is_some());
    // The default leads, so a refusal names the fields in the order they were tried.
    let texts: Vec<(&str, Option<&str>)> = default
        .into_iter()
        .chain(
            base_obj
                .keys()
                .map(String::as_str)
                .filter(|name| Some(*name) != default),
        )
        .filter_map(|name| Some((name, Some(text(name)?))))
        .collect();
    if texts.is_empty() {
        return Err(
            "Artifact text replacement needs a string field to edit; this artifact has none"
                .to_string(),
        );
    }
    edit.apply_where_found(&FieldSearch {
        noun: FieldNoun::Field,
        owner: "this artifact",
        default,
        texts: &texts,
    })
}

/// Merge a `patch` payload's keys over the existing artifact object (shallow,
/// per-key). A non-object base (or non-object patch) yields the patch as-is.
fn merge_artifact_payload(base: serde_json::Value, patch: &serde_json::Value) -> serde_json::Value {
    match base {
        serde_json::Value::Object(mut base_obj) => {
            if let Some(obj) = patch.as_object() {
                for (key, value) in obj {
                    base_obj.insert(key.clone(), value.clone());
                }
            }
            serde_json::Value::Object(base_obj)
        }
        _ => patch.clone(),
    }
}

/// A `page` artifact is the page store's alone: it validates a page's files,
/// versions it across a thread's sessions, and keeps it out of the terminal
/// contract. A generic write that would create one is refused toward the
/// address that does all of that.
fn refuse_generic_page(artifact_type: Option<&str>) -> Result<(), String> {
    if artifact_type == Some(cairn_core::pages::PAGE_ARTIFACT_TYPE) {
        return Err(
            "A page is written at cairn:~/pages/<name>, which checks its files and versions it across the thread's sessions; a generic artifact named `page` is refused."
                .to_string(),
        );
    }
    Ok(())
}

/// Resolve an artifact write's stored identity and schema type.
///
/// Resolve a written artifact's stored identity `(artifact_type, output_name)`.
///
/// The addressed `cairn:~/<name>` is the artifact's identity: the name keys its
/// per-name version chain (`output_name`) and labels the row (`artifact_type`).
/// When the caller used the generic `/artifact` alias (no name), fall back to the
/// node's terminal contract name.
fn artifact_identity(
    contract: &ResolvedArtifactContract,
    artifact_name: Option<&str>,
) -> Result<(String, String), String> {
    use cairn_core::artifacts::writes::REVIEW_VERDICT_TYPE as VERDICT_TYPE;

    let name = artifact_name
        .or_else(|| {
            contract
                .recipe_terminal
                .then_some(contract.terminal_name.as_deref())
                .flatten()
        })
        .unwrap_or("document");
    if contract.recipe_terminal
        && contract.addressed == AddressedArtifact::Terminal
        && matches!(&contract.validation_schema, Some(cairn_core::models::OutputSchema::Preset(preset)) if preset == VERDICT_TYPE)
    {
        return Ok((VERDICT_TYPE.to_string(), name.to_string()));
    }
    if name == VERDICT_TYPE {
        return Err(
            "The review-verdict type is reserved for a recipe's verdict output.".to_string(),
        );
    }
    Ok((name.to_string(), name.to_string()))
}

/// The job whose authenticated agent run made this request, or `None` when no
/// agent run did. A desktop operator's request carries no run, and a caller
/// that speaks for no run names none. The CLI's `_cairn_origin` stamp is not
/// consulted: an agent's own shell runs the CLI under its run, and that write
/// is still the agent's, so the review push must leave it out.
async fn writing_agent_job(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    if request.speaks_for_no_run() {
        return None;
    }
    cairn_core::internal::callback::run_context::authenticated_agent(&orch.db, request)
        .await
        .ok()
        .map(|agent| agent.job_id)
}

#[cfg(test)]
mod tests {
    use super::{
        apply_artifact_patch, drop_inherited_undeclared_keys, merge_artifact_payload,
        refuse_thread_session_artifact, reject_undeclared_artifact_keys, resolve_confirmed,
        should_arm_output_artifact_interrupt, validate_against_schema,
    };
    use cairn_core::models::ConfirmPolicy;
    use serde_json::json;

    #[test]
    fn a_closed_schema_sheds_inherited_undeclared_keys_and_an_open_one_keeps_them() {
        let closed = json!({
            "type": "object",
            "properties": {"current_intent": {"type": "string"}},
            "additionalProperties": false
        });
        let mut merged = json!({"current_intent": "x", "rulings_append": null});
        drop_inherited_undeclared_keys(&closed, None, &mut merged);
        assert_eq!(merged, json!({"current_intent": "x"}));
        validate_against_schema(&closed, &merged).expect("the shed object validates");

        // A key the caller sent is not inherited, so it is never shed here: it
        // stays to fail validation rather than vanishing from an accepted write.
        let submitted = json!({"current_intent": "y", "rulings_append": []});
        let mut merged = submitted.clone();
        drop_inherited_undeclared_keys(&closed, submitted.as_object(), &mut merged);
        assert_eq!(merged, submitted);
        assert!(validate_against_schema(&closed, &merged).is_err());

        let open = json!({
            "type": "object",
            "properties": {"title": {"type": "string"}}
        });
        let mut merged = json!({"title": "x", "field": "content"});
        drop_inherited_undeclared_keys(&open, None, &mut merged);
        assert_eq!(merged, json!({"title": "x", "field": "content"}));
    }

    #[test]
    fn a_thread_session_artifact_is_refused_with_where_its_record_lives() {
        refuse_thread_session_artifact(0, 0, "library", None, Some("arc")).unwrap_err();
        refuse_thread_session_artifact(0, 0, "library", None, Some("plan")).unwrap_err();
        assert!(
            refuse_thread_session_artifact(0, 0, "library", Some("research"), Some("plan")).is_ok(),
            "a thread's sub-agent task keeps its return artifact"
        );
        assert!(refuse_thread_session_artifact(12, 1, "builder", None, Some("plan")).is_ok());
    }

    #[test]
    fn create_takes_policy() {
        assert!(!resolve_confirmed(false, None, ConfirmPolicy::User, false));
        assert!(resolve_confirmed(false, None, ConfirmPolicy::Auto, false));
    }

    /// A resume gate is a new request on every write: a create or a patch,
    /// after a confirmed version or not, is stored unconfirmed.
    #[test]
    fn every_resume_gate_version_waits_for_its_own_confirmation() {
        for is_patch in [false, true] {
            for prior in [None, Some(false), Some(true)] {
                assert!(!resolve_confirmed(
                    is_patch,
                    prior,
                    ConfirmPolicy::User,
                    true
                ));
            }
        }
    }

    #[test]
    fn edit_after_confirmation_never_rearms_the_gate() {
        // The one-shot guarantee: once confirmed, any later write keeps it
        // confirmed regardless of policy or mode.
        assert!(resolve_confirmed(
            true,
            Some(true),
            ConfirmPolicy::User,
            false
        ));
        assert!(resolve_confirmed(
            false,
            Some(true),
            ConfirmPolicy::User,
            false
        ));
        assert!(resolve_confirmed(
            true,
            Some(true),
            ConfirmPolicy::Auto,
            false
        ));
    }

    #[test]
    fn create_pr_artifact_details_detects_stored_create_pr_name() {
        // The generic `/artifact` alias resolves its identity to the terminal
        // name, so a create-pr write is stored under `output_name = create-pr`.
        let payload = json!({"title":"Updated PR", "body":"Fresh description"});
        let details =
            super::create_pr_artifact_details(&payload, None, Some("create-pr"), "create-pr");
        assert_eq!(
            details,
            Some((
                "Updated PR".to_string(),
                Some("Fresh description".to_string())
            ))
        );
    }

    #[test]
    fn create_pr_artifact_details_ignores_non_pr_artifacts() {
        let payload = json!({"title":"Plan", "body":"Not a PR"});
        assert!(
            super::create_pr_artifact_details(&payload, Some("plan"), Some("plan"), "plan")
                .is_none()
        );
    }

    #[test]
    fn output_artifact_interrupt_arms_only_matching_creates() {
        assert!(should_arm_output_artifact_interrupt(
            false,
            Some("create-pr"),
            Some("create-pr"),
            true
        ));
        assert!(!should_arm_output_artifact_interrupt(
            true,
            Some("create-pr"),
            Some("create-pr"),
            true
        ));
        assert!(!should_arm_output_artifact_interrupt(
            false,
            Some("notes"),
            Some("create-pr"),
            true
        ));
        assert!(!should_arm_output_artifact_interrupt(
            false,
            Some("create-pr"),
            Some("create-pr"),
            false
        ));
        assert!(should_arm_output_artifact_interrupt(
            false,
            Some("checkpoint"),
            None,
            true
        ));
        assert!(should_arm_output_artifact_interrupt(
            false,
            None,
            Some("document"),
            true
        ));
    }

    /// [`apply_artifact_patch`] with the adjustments it reports rendered as
    /// the reply lines they become.
    fn patch_artifact(
        base: serde_json::Value,
        patch: &serde_json::Value,
    ) -> Result<(serde_json::Value, String), String> {
        let mut adjustments = Vec::new();
        let patched = apply_artifact_patch(base, patch, &mut adjustments)?;
        Ok((patched, cairn_common::adjustment::render(&adjustments)))
    }

    #[test]
    fn patch_merges_over_base_keeping_unedited_fields() {
        let base = json!({"title": "Original", "content": "old", "summary": "s"});
        let (merged, _) = patch_artifact(base, &json!({"content": "new"})).unwrap();
        // Edited field updated; required + untouched fields preserved.
        assert_eq!(merged["title"], "Original");
        assert_eq!(merged["content"], "new");
        assert_eq!(merged["summary"], "s");
    }

    #[test]
    fn text_patch_updates_content_and_discards_helper_keys() {
        let base = json!({"title": "Original", "content": "old text", "summary": "s"});
        let (patched, _) = patch_artifact(
            base,
            &json!({"old_string": "old", "new_string": "new", "replace_all": true}),
        )
        .unwrap();

        assert_eq!(patched["content"], "new text");
        assert!(patched.get("old_string").is_none());
        assert!(patched.get("new_string").is_none());
        assert!(patched.get("replace_all").is_none());
        assert!(patched.get("field").is_none());
    }

    #[test]
    fn text_patch_can_target_explicit_summary_field() {
        let base = json!({"title": "Original", "content": "unchanged", "summary": "stale summary"});
        let (patched, _) = patch_artifact(
            base,
            &json!({"old_string": "stale", "new_string": "fresh", "field": "summary"}),
        )
        .unwrap();

        assert_eq!(patched["content"], "unchanged");
        assert_eq!(patched["summary"], "fresh summary");
    }

    /// The default field keeps an edit it contains even when another field
    /// contains old_string too, and says nothing about where it went.
    #[test]
    fn text_patch_defaults_to_content_before_body() {
        let base = json!({"title": "Original", "content": "stale content", "body": "stale body"});
        let (patched, adjusted) =
            patch_artifact(base, &json!({"old_string": "stale", "new_string": "fresh"})).unwrap();

        assert_eq!(patched["content"], "fresh content");
        assert_eq!(patched["body"], "stale body");
        assert_eq!(adjusted, "");
    }

    #[test]
    fn text_patch_falls_back_to_the_one_other_field_containing_old_string() {
        let base = json!({"title": "Stale title", "body": "PR body"});
        let (patched, adjusted) =
            patch_artifact(base, &json!({"old_string": "Stale", "new_string": "Fresh"})).unwrap();

        assert_eq!(patched["title"], "Fresh title");
        assert_eq!(patched["body"], "PR body");
        assert_eq!(
            adjusted,
            "Adjusted: `payload.field` absent (`body` by default) \u{2192} `title` (the only field containing old_string)."
        );
    }

    #[test]
    fn text_patch_refuses_old_string_in_several_non_default_fields() {
        let base = json!({"content": "x", "summary": "stale", "title": "stale"});
        let refusal =
            patch_artifact(base, &json!({"old_string": "stale", "new_string": "y"})).unwrap_err();
        assert!(
            refusal.contains(
                "old_string occurs in more than one field of this artifact: summary, title."
            ),
            "{refusal}"
        );
    }

    #[test]
    fn text_patch_rejects_missing_old_string() {
        let base = json!({"title": "Original", "content": "current text"});
        let refusal = patch_artifact(
            base,
            &json!({"old_string": "missing", "new_string": "fresh"}),
        )
        .unwrap_err();
        assert!(refusal.starts_with("old_string not found"), "{refusal}");
        assert!(
            refusal.contains("Searched every text field of this artifact: content, title; old_string matched in none of them."),
            "{refusal}"
        );
    }

    #[test]
    fn text_patch_rejects_duplicate_match_without_replace_all() {
        let base = json!({"title": "Original", "content": "dup dup"});
        patch_artifact(base, &json!({"old_string": "dup", "new_string": "new"})).unwrap_err();
    }

    #[test]
    fn text_patch_replace_all_updates_every_match() {
        let base = json!({"title": "Original", "content": "dup dup"});
        let (patched, _) = patch_artifact(
            base,
            &json!({"old_string": "dup", "new_string": "new", "replace_all": true}),
        )
        .unwrap();

        assert_eq!(patched["content"], "new new");
    }

    #[test]
    fn text_patch_rejects_mixed_field_updates() {
        let base =
            json!({"title": "Original", "content": "stale content", "summary": "old summary"});
        patch_artifact(
            base,
            &json!({"old_string": "stale", "new_string": "fresh", "summary": "new summary"}),
        )
        .unwrap_err();
    }

    /// The board artifact's actual corruption, reproduced at the write seam: a
    /// patch reaching for a text replacement but missing `old_string` is read as
    /// a field merge, and both keys would land in the stored object verbatim.
    #[test]
    fn a_payload_key_the_artifact_has_no_field_for_is_refused() {
        let schema = json!({
            "type": "object",
            "properties": {"title": {"type": "string"}, "scratch": {"type": "string"}},
            "required": ["title"]
        });

        reject_undeclared_artifact_keys(&schema, &json!({"field": "scratch", "content": "x"}))
            .unwrap_err();
    }

    /// The schema-open case and the well-formed case both still write.
    #[test]
    fn declared_keys_and_open_schemas_still_write() {
        let schema = json!({
            "type": "object",
            "properties": {"title": {"type": "string"}, "scratch": {"type": "string"}}
        });
        assert!(reject_undeclared_artifact_keys(&schema, &json!({"scratch": "s"})).is_ok());

        let open = json!({
            "type": "object",
            "additionalProperties": true,
            "properties": {"title": {"type": "string"}}
        });
        assert!(reject_undeclared_artifact_keys(&open, &json!({"anything": 1})).is_ok());

        // No declared vocabulary to check against.
        let shapeless = json!({"type": "object"});
        assert!(reject_undeclared_artifact_keys(&shapeless, &json!({"anything": 1})).is_ok());
    }

    #[test]
    fn patch_adds_new_keys() {
        let merged = merge_artifact_payload(json!({"title": "t"}), &json!({"content": "c"}));
        assert_eq!(merged["title"], "t");
        assert_eq!(merged["content"], "c");
    }
}

#[cfg(test)]
mod review_push_tests;

#[cfg(test)]
mod terminal_handoff_tests {
    use cairn_core::internal::agent_process::process::{GoalPause, RunHandle};
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core::internal::storage::{LocalDb, RowExt};
    use serde_json::json;
    use std::sync::Arc;

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>, tempfile::TempDir) {
        let local =
            Arc::new(cairn_core::internal::storage::migrated_test_db("terminal-handoff.db").await);
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(
            cairn_core::internal::storage::SearchIndex::open_or_create(dir.path().join("idx"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core::internal::db::DbState::new(local.clone(), index)),
            Arc::new(cairn_core::internal::services::testing::TestServicesBuilder::new().build()),
            dir.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        (orch, local, dir)
    }

    /// An execution-less job's writes are never user-gated: with no recipe
    /// node and execution there is no terminal or `context-self` policy to
    /// take, so every version is stored confirmed and none can become a
    /// pending approval. That is why no execution-less path recomputes an
    /// issue's `needs_approval` on an artifact write.
    #[tokio::test]
    async fn an_execution_less_jobs_writes_are_never_user_gated() {
        let (orch, db, _dir) = orch_with_db().await;
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1);
             INSERT INTO jobs (id, issue_id, project_id, status, uri_segment, created_at, updated_at) VALUES ('solo','i','p','running','planner',1,1);",
        )
        .await
        .unwrap();
        for name in [None, Some("plan"), Some("proposal")] {
            let contract = cairn_core::artifacts::contract::resolve_artifact_contract(
                &orch, "solo", None, name,
            )
            .await;
            assert!(
                matches!(
                    contract.confirm_policy,
                    cairn_core::models::ConfirmPolicy::Auto
                ),
                "{name:?}"
            );
            assert!(!contract.is_resume_gate(), "{name:?}");
        }
    }

    /// A call contract whose custom schema requires a numeric `score`.
    fn score_contract() -> String {
        serde_json::to_string(&cairn_core::models::DelegatedOutputContract {
            schema_type: cairn_core::models::OutputSchema::Custom(json!({
                "type": "object",
                "properties": {"score": {"type": "number"}},
                "required": ["score"],
                "additionalProperties": false
            })),
            tool_name: None,
            description: None,
        })
        .unwrap()
    }

    /// Seed a node-less call: a job carrying a persisted `output_contract` and
    /// its live run.
    async fn seed_call(db: &LocalDb, job_id: &str, run_id: &str, contract: String) {
        for sql in [
            "INSERT OR IGNORE INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)",
            "INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        db.execute(
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, agent_config_id, output_contract, created_at, updated_at) VALUES (?1,'e','i','p','running','web-researcher',?2,1,1)",
            (job_id, contract.as_str()),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES (?1,?2,'i','live',1,1)",
            (run_id, job_id),
        )
        .await
        .unwrap();
    }

    async fn artifact_count(db: &LocalDb, job_id: &str) -> i64 {
        let job_id = job_id.to_string();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM artifacts WHERE job_id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                row.i64(0)
            })
        })
        .await
        .unwrap()
    }

    /// The terminal write through the handler itself, on a Codex run: it arms
    /// the boundary and pauses the goal under the boundary's own claim before
    /// it returns. A thread with no goal is sent no status, and a refused pause
    /// still stores the write and arms the boundary, which pauses again.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_terminal_write_pauses_the_codex_goal_before_it_returns() {
        use cairn_core::internal::backends::codex::FakeRefusal;
        for (goal, refusal) in [
            (Some("active"), FakeRefusal::Nothing),
            (None, FakeRefusal::Nothing),
            (Some("active"), FakeRefusal::Pause),
        ] {
            let fail_pause = refusal == FakeRefusal::Pause;
            let (orch, db, _dir) = orch_with_db().await;
            seed_call(&db, "j-call", "r-call", score_contract()).await;
            db.execute(
                "UPDATE jobs SET uri_segment = 'caller' WHERE id = 'j-call'",
                (),
            )
            .await
            .unwrap();
            let (control, requests, _) =
                cairn_core::internal::backends::codex::fake_goal_control_for_test(
                    goal, refusal, "p2", "p1",
                );
            let mut handle = RunHandle::new(
                Arc::new(std::sync::Mutex::new(None)),
                Arc::new(std::sync::Mutex::new(Some(control))),
                None,
                Some("j-call".into()),
            );
            handle.backend = Some("codex".into());
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .register("r-call".into(), handle);
            let request = McpCallbackRequest {
                cwd: std::env::temp_dir().to_string_lossy().to_string(),
                run_id: Some("r-call".to_string()),
                tool: "write".to_string(),
                payload: json!({}),
                ..Default::default()
            };

            super::write_artifact_change(
                &orch,
                &request,
                "prj",
                7,
                1,
                "caller",
                None,
                Some("return"),
                &json!({"score": 7}),
                false,
                false,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("goal {goal:?}, fail {fail_pause}: {error}"));

            let case = format!("goal {goal:?}, pause refused {fail_pause}");
            assert!(orch.process_state.terminal_tool_armed("r-call"), "{case}");
            assert_eq!(artifact_count(&db, "j-call").await, 1, "{case}");
            let sent: Vec<String> = requests
                .lock()
                .unwrap()
                .iter()
                .map(|request| {
                    let method = request["method"].as_str().unwrap_or_default();
                    match request["params"]["status"].as_str() {
                        Some(status) => format!("{method} {status}"),
                        None => method.to_string(),
                    }
                })
                .collect();
            let observed =
                cairn_core::internal::backends::stdin::inspect_goal(&orch.process_state, "r-call")
                    .unwrap();
            match (goal, fail_pause) {
                (Some(_), false) => {
                    assert_eq!(
                        sent,
                        ["thread/goal/get", "thread/goal/set paused"],
                        "{case}"
                    );
                    let observed = observed.expect("the goal is still there");
                    assert_eq!(
                        serde_json::to_value(observed.status).unwrap(),
                        json!("paused")
                    );
                    assert!(
                        matches!(observed.claim, Some(GoalPause::Interrupted)),
                        "the pause stakes the boundary's own claim: {:?}",
                        observed.claim
                    );
                }
                (None, _) => {
                    assert_eq!(sent, ["thread/goal/get"], "{case}: no status is set");
                    assert!(observed.is_none(), "{case}");
                }
                (Some(_), true) => {
                    // A refused status write is followed by the client's own
                    // read of what the provider holds; nothing else is set.
                    assert_eq!(
                        sent[..2],
                        ["thread/goal/get", "thread/goal/set paused"],
                        "{case}"
                    );
                    assert!(
                        sent[2..].iter().all(|request| request == "thread/goal/get"),
                        "{case}: {sent:?}"
                    );
                    let observed = observed.expect("the goal is still there");
                    assert_eq!(
                        serde_json::to_value(observed.status).unwrap(),
                        json!("active"),
                        "{case}: the refused pause left it for the boundary"
                    );
                    assert!(observed.claim.is_none(), "{case}: {:?}", observed.claim);
                }
            }
        }
    }
}
