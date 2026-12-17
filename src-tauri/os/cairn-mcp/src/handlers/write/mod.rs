//! Write-verb MCP handler.

mod client;
pub(crate) mod file_mutations;
mod home_targets;
mod logical_snapshot;
pub(crate) mod outcome;
mod preview;
mod scratch;
use cairn_core::internal::callback::write_replay as replay;
use cairn_core::internal::callback::write_report as types;
mod workspace_store;

use self::file_mutations::{
    apply_logical_file_batch, apply_prepared_logical, finalize_file_commit,
    record_agent_file_change, reverted_file_changes, CommitOutcome, FileBatchSuccess,
};
use self::preview::{handle_apply_change, preview_change};
use cairn_common::authorization::AuthorityRequest;
use cairn_core::internal::callback::target::{target_family, target_is_rebase, TargetFamily};
use cairn_core::internal::callback::types::{ChangeMode, ChangePayload, McpCallbackRequest};
use cairn_core::internal::callback::write_report::{
    build_failure, empty_change_report, mode_name, refused_delivery, report_unreported_items,
    resource_failure, AppliedChange, ChangeFailure, CommitReport, IndexedChange, IndexedFailure,
};
use cairn_core::internal::messages::transcript::build_current_event_uri;
use cairn_core::internal::orchestrator::base_advance::preparation::{
    prepare_branch, PreparationPurpose, PreparationRequest, PreparedBranch, PREPARATION_ATTEMPTS,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::blocking::blocking_append_kind;
use cairn_core::internal::resource_support::blocking::validate_blocking_group;
use cairn_core_base::storage::RowExt;
use cairn_platform::stack::{off_frame, off_frame_typed};

use cairn_core::internal::callback::types::is_change_tool_name;

/// The first item that addresses a node's `rebase` resource. Every one of its
/// actions (`replay`, `fast-forward-from-origin`, `dismiss-acceptance`) takes
/// the project store lock
/// inline, which a batch carrying file edits already holds for its whole
/// logical transaction, and that lock is not reentrant.
fn rebase_item_index(
    changes: &[cairn_core::internal::callback::types::ChangeItem],
) -> Option<usize> {
    changes
        .iter()
        .position(|item| target_is_rebase(&item.target))
}

/// The first item that patches a node artifact with a pull-request `action`
/// (merge, close, refresh, publish). Each pushes, merges, or queries the
/// remote, and takes the store lock or a branch reservation to do it, so it
/// cannot run inside a file batch's store-lock hold. An artifact content edit
/// is not one: its pull-request sync is deferred past the hold instead.
fn pr_action_item_index(
    changes: &[cairn_core::internal::callback::types::ChangeItem],
) -> Option<usize> {
    changes.iter().position(|item| {
        item.mode == ChangeMode::Patch
            && item
                .payload
                .as_ref()
                .is_some_and(|payload| payload.get("action").is_some())
            && cairn_uri::parse_uri(&item.target)
                .and_then(|parsed| cairn_uri::delegate_thread_descendant(parsed).ok())
                .is_some_and(|resource| {
                    matches!(resource, cairn_uri::CairnResource::NodeArtifact { .. })
                })
    })
}

/// What a page-origin batch may not be: anything but structured row writes to
/// canonical thread-database targets, with no batch-level option.
///
/// The page bridge (`pages::write`) checks the page's manifest before it
/// dispatches; this is the write path's own floor under it, so a request
/// carrying a page origin reaches nothing else here however it was built: not
/// a file, not an operator-only resource such as a tenet verdict or a
/// settings section, and not a `cairn:~/` shorthand that would need a run to
/// resolve. Ownership of the named thread is then `owned_thread_scope`'s, which
/// takes the owner from the same origin.
fn row_origin_refusal(
    payload: &ChangePayload,
    instrument: &cairn_common::protocol::RowWriteInstrument,
) -> Option<(usize, String)> {
    let noun = instrument.noun();
    if payload.commit_msg.is_some() || payload.preview.is_some() {
        return Some((
            0,
            format!(
                "a write through {noun} carries only changes and atomic: drop commit_msg and preview (a row write commits nothing and has nothing to preview)"
            ),
        ));
    }
    payload.changes.iter().enumerate().find_map(|(index, item)| {
        let resource = cairn_uri::parse_uri(&item.target)
            .and_then(|parsed| cairn_uri::delegate_thread_descendant(parsed).ok());
        // A collection patch or delete is admitted only scoped by where=,
        // which the dispatch arm enforces as it does for every writer.
        let allowed = matches!(
            (resource, item.mode),
            (
                Some(cairn_uri::CairnResource::ThreadDbTable { .. }),
                ChangeMode::Append | ChangeMode::Patch | ChangeMode::Delete
            ) | (
                Some(cairn_uri::CairnResource::ThreadDbRow { .. }),
                ChangeMode::Patch | ChangeMode::Delete
            )
        );
        (!allowed).then(|| {
            (
                index,
                format!(
                    "{}: {noun} writes only rows of one thread's tables (append to .../db/<table>, patch or delete .../db/<table>/<pk> or .../db/<table>?where=...)",
                    item.target
                ),
            )
        })
    })
}

/// [`refused_delivery`] for a delivery refused before its payload is
/// normalized: its items come from the raw payload when it parses as a batch,
/// and otherwise the refusal stands for the batch as a whole.
fn refused_raw_delivery(payload: &serde_json::Value, message: &str) -> String {
    let mut payload = payload.clone();
    cairn_common::change_validation::normalize_change_value(&mut payload);
    match serde_json::from_value::<ChangePayload>(payload) {
        Ok(parsed) if !parsed.changes.is_empty() => refused_delivery(&parsed.changes, message),
        _ => change_report_json(
            Vec::new(),
            vec![ChangeFailure {
                index: 0,
                target: String::new(),
                mode: "write".to_string(),
                kind: "replay".to_string(),
                error: message.to_string(),
            }],
            None,
            false,
        ),
    }
}

/// The report of a batch refused at item `index` before anything applied: that
/// item carries `message`, and every other item says it was not applied.
fn deny_change(
    changes: &[cairn_core::internal::callback::types::ChangeItem],
    index: usize,
    message: String,
) -> String {
    let IndexedFailure { failure, .. } = *build_failure(index, &changes[index], message);
    let mut failures = vec![failure];
    report_unreported_items(
        changes,
        &[],
        &mut failures,
        &format!("Not applied: item {index} was refused, so nothing in this batch was applied."),
    );
    serde_json::to_string(&empty_change_report(
        Vec::new(),
        failures,
        None,
        false,
        false,
    ))
    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"))
}

/// The report of an atomic write that stopped at its first failure: what
/// applied before it, the failure, and every item it did not reach.
fn atomic_stop_report(
    changes: &[cairn_core::internal::callback::types::ChangeItem],
    applied: Vec<AppliedChange>,
    failure: ChangeFailure,
    commit: Option<CommitReport>,
) -> String {
    let stopped_at = failure.index;
    let mut failures = vec![failure];
    report_unreported_items(
        changes,
        &applied,
        &mut failures,
        &format!(
            "Not attempted: item {stopped_at} failed and this write is atomic, so it stopped there."
        ),
    );
    change_report_json(applied, failures, commit, true)
}

/// Build a single-failure change report carrying the rendered multi-error
/// validation message. The validator reports every problem at once; this maps
/// that into the report's `failures` shape, keyed to the first offending item so
/// the index/target/mode fields point somewhere useful.
fn validation_failure_report(
    request: &McpCallbackRequest,
    errors: &[cairn_common::change_validation::ChangeValidationError],
) -> String {
    let message = cairn_common::change_validation::render_validation_errors(errors);
    let first_index = errors.iter().find_map(|e| e.index).unwrap_or(0);
    let items = request
        .payload
        .get("changes")
        .and_then(|c| c.as_array())
        .map(Vec::as_slice)
        .unwrap_or_default();
    let field = |index: usize, key: &str| {
        items
            .get(index)
            .and_then(|item| item.get(key))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    let failure_at = |index: usize, error: String| ChangeFailure {
        index,
        target: field(index, "target"),
        mode: field(index, "mode"),
        kind: "validation".to_string(),
        error,
    };

    // The rendered message covers every problem; each other item is reported
    // too, so none is missing from the report.
    let mut failures = vec![failure_at(first_index, message)];
    failures.extend((0..items.len()).filter(|i| *i != first_index).map(|index| {
        failure_at(
            index,
            format!(
                "Not applied: this batch failed validation (see item {first_index}), so nothing \
                 in it was applied."
            ),
        )
    }));
    failures.sort_by_key(|failure| failure.index);
    serde_json::to_string(&empty_change_report(
        Vec::new(),
        failures,
        None,
        false,
        false,
    ))
    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"))
}

fn change_report_json(
    applied: Vec<AppliedChange>,
    failures: Vec<ChangeFailure>,
    commit: Option<CommitReport>,
    transactional: bool,
) -> String {
    let partial_success = !applied.is_empty() && !failures.is_empty();
    serde_json::to_string(&empty_change_report(
        applied,
        failures,
        commit,
        partial_success,
        transactional,
    ))
    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"))
}

/// Append the synchronous when:write check-runner summary (when present) to a
/// tool result, separated by a blank line. A no-op when no checks applied.
fn append_check_summary(text: String, summary: &Option<String>) -> String {
    match summary {
        Some(s) => format!("{text}\n\n{s}"),
        None => text,
    }
}

fn apply_file_changes<'a>(
    request: &McpCallbackRequest,
    batch: &'a [IndexedChange<'a>],
    allow_escape: bool,
    atomic: bool,
    logical_snapshot: &mut logical_snapshot::LogicalSnapshot,
    effects: &file_mutations::ItemFileEffects,
) -> Vec<Result<FileBatchSuccess, Box<IndexedFailure>>> {
    let batch_start = logical_snapshot.clone();
    let mut results = apply_file_changes_from(
        request,
        batch,
        allow_escape,
        atomic,
        logical_snapshot,
        effects,
    );
    for failure in results
        .iter_mut()
        .filter_map(|result| result.as_mut().err())
    {
        file_mutations::note_text_edited_away(batch, &batch_start, allow_escape, failure);
    }
    results
}

fn apply_file_changes_from<'a>(
    request: &McpCallbackRequest,
    batch: &'a [IndexedChange<'a>],
    allow_escape: bool,
    atomic: bool,
    logical_snapshot: &mut logical_snapshot::LogicalSnapshot,
    effects: &file_mutations::ItemFileEffects,
) -> Vec<Result<FileBatchSuccess, Box<IndexedFailure>>> {
    if atomic {
        let result =
            apply_logical_file_batch(request, batch, allow_escape, logical_snapshot, effects);
        if let Ok(success) = &result {
            apply_snapshot_mutations(logical_snapshot, &success.logical_mutations);
        }
        return vec![result];
    }
    let mut results = Vec::with_capacity(batch.len());
    for change in batch {
        let result = apply_logical_file_batch(
            request,
            &[IndexedChange {
                index: change.index,
                item: change.item,
            }],
            allow_escape,
            logical_snapshot,
            effects,
        );
        if let Ok(success) = &result {
            apply_snapshot_mutations(logical_snapshot, &success.logical_mutations);
        }
        results.push(result);
    }
    results
}

fn apply_snapshot_mutations(
    snapshot: &mut logical_snapshot::LogicalSnapshot,
    mutations: &[cairn_vcs::LogicalTreeMutation],
) {
    for mutation in mutations {
        snapshot.insert(format!("file:{}", mutation.path), mutation.content.clone());
    }
}

pub(crate) use client::serve_client_write;

/// Serve one `write` call.
///
/// Returned erased, so a caller's `Send` proof stops here instead of descending
/// through the whole write, which can itself reach this function again (a
/// preview's apply).
pub fn handle_write<'a>(
    orch: &'a Orchestrator,
    request: &'a McpCallbackRequest,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    handle_write_with_expected_hashes(orch, request, &[])
}

/// Serve one `write` a JavaScript cell makes, answered to that cell by
/// `deadline`.
///
/// `request` is the child the host derived from the cell's authenticated
/// parent: a fresh callback id, no provider tool use, a payload the host
/// checked carries no call metadata. It is served by the ordinary write, with
/// its validation, permissions, fences, branch serialization and commit rules,
/// under a delivery and replay identity of its own, so nothing it does is
/// recorded against the outer call or a sibling child. An approval it needs
/// is asked for this child alone and waited on inline until `deadline`, then
/// withdrawn. What completes only by parking the run is refused before any
/// effect ([`inline_child_refusal`]).
///
/// The write runs as its own task, which this future owns as a transport
/// owns a top-level call's. Dropped before an effect began (the cell was
/// cancelled, exited or ran out of time), the task is aborted and any approval
/// it is waiting on is withdrawn. Dropped after, it is asked to stop at its
/// next item boundary and left to finish; it then reports its outcome to its
/// job in one late notice (`outcome::finish_late`), keyed by the child's own
/// callback id.
pub async fn handle_inline_child_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadline: std::time::Instant,
) -> String {
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, DropAction};
    use cairn_core::internal::security::{Crossing, ObservedSafe};

    struct Held {
        abort: Option<tokio::task::AbortHandle>,
        delivery: std::sync::Arc<Delivery>,
    }
    impl Drop for Held {
        fn drop(&mut self) {
            if let Some(abort) = self.abort.take() {
                if self.delivery.on_unanswered_drop() == DropAction::Abort {
                    abort.abort();
                }
            }
        }
    }

    let delivery = Delivery::inline_child(deadline);
    let task = {
        let (orch, request, delivery) = (orch.clone(), request.clone(), delivery.clone());
        cairn_common::task::spawn(async move {
            let content = serve_delivery(
                delivery.clone(),
                // A fresh identity cell: the outer call's, if dispatch scoped
                // one, would hand this child a sibling child's ledger identity.
                replay::scope_delivery(async {
                    if request.api_client().is_some() {
                        serve_client_write(&orch, &request).await
                    } else {
                        handle_write(&orch, &request).await
                    }
                }),
            )
            .await;
            let content = ObservedSafe::observe(content, Crossing::FinalResponse).into_inner();
            if !delivery.claim_inline() {
                outcome::finish_late(&orch, &request, &delivery, &content).await;
            }
            content
        })
    };
    let mut held = Held {
        abort: Some(task.abort_handle()),
        delivery,
    };
    let answer = task.await;
    held.abort = None;
    answer.unwrap_or_else(|error| {
        refused_raw_delivery(
            &request.payload,
            &format!("Unconfirmed: the write's task ended without answering ({error}). Whatever it did is in its outcome record; read cairn:~/writes before sending it again."),
        )
    })
}

/// What a JavaScript cell's child write is told in place of a suspension. Its
/// permission waits withdraw rather than park, so this guards the one answer
/// a child must never return.
const INLINE_CHILD_SUSPENDED: &str = "Not applied: this change needs an approval that was not answered while the JavaScript cell could wait, so the request was withdrawn and nothing in this batch was applied. Make the change with a top-level write call, which waits for the answer.";

/// The answer to a permission wait that suspended the run: the suspend
/// `marker` for an ordinary call, a refusal of item `index` for a JavaScript
/// cell's child.
fn suspended_answer(
    changes: &[cairn_core::internal::callback::types::ChangeItem],
    index: usize,
    marker: &str,
) -> String {
    if cairn_core::internal::callback::delivery::serving_inline_child() {
        deny_change(changes, index, INLINE_CHILD_SUSPENDED.to_string())
    } else {
        marker.to_string()
    }
}

/// Why a JavaScript cell's child write cannot run, if it cannot: the first
/// item that completes only by parking its call (a waiting task, call,
/// question or request append; a resume-gate artifact), or a preview or apply,
/// whose round trip is addressed to a transcript event a child call does not
/// have. Asked once targets are canonical and before anything applies or any
/// approval is raised; each refusal names the top-level call that does it.
async fn inline_child_refusal(
    orch: &Orchestrator,
    payload: &ChangePayload,
) -> Option<(usize, String)> {
    const TOP_LEVEL: &str =
        "Nothing in this batch was applied. Make this change with a top-level write call instead.";
    if let Some(index) = payload
        .changes
        .iter()
        .position(|item| item.mode == ChangeMode::Apply)
    {
        return Some((
            index,
            format!("A preview's apply cannot run from JavaScript: it re-runs the top-level call that made the preview. {TOP_LEVEL}"),
        ));
    }
    let previews = match payload.preview {
        Some(preview) => preview,
        None => payload
            .changes
            .iter()
            .any(|item| item.mode == ChangeMode::Rename),
    };
    if previews {
        return Some((
            0,
            "A preview cannot be made from JavaScript: its apply_uri names the calling transcript event, and a call made from a cell has none. Pass preview:false to apply directly (a rename previews unless told not to), or preview with a top-level write call. Nothing in this batch was applied.".to_string(),
        ));
    }
    for (index, item) in payload.changes.iter().enumerate() {
        if let Some(kind) = blocking_append_kind(item) {
            if cairn_common::blocking_append::append_waits(kind, item.payload.as_ref()) {
                return Some((
                    index,
                    format!("This append waits for its result, which can outlast the JavaScript cell that made it. {TOP_LEVEL} Or file it without waiting (background:true on a task or call, blocking:false on a question, wait:false on a request) and read its handle's result later."),
                ));
            }
        }
        if matches!(target_family(&item.target), Ok(TargetFamily::Resource))
            && cairn_core::internal::execution::gates::resume_gate::writes_resume_gate(orch, item)
                .await
        {
            return Some((
                index,
                format!("A resume-gate artifact write holds its call until the gate owner answers, which can outlast the JavaScript cell that made it. {TOP_LEVEL}"),
            ));
        }
    }
    None
}

fn handle_write_with_expected_hashes<'a>(
    orch: &'a Orchestrator,
    request: &'a McpCallbackRequest,
    expected_hashes: &'a [types::TargetHash],
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    Box::pin(async move {
        let delivery =
            cairn_core::internal::callback::delivery::current_delivery().unwrap_or_default();
        cairn_core::internal::callback::delivery::serve_delivery(
            delivery,
            // WHY: boxed before the scopes take it; each wrapper holds the
            // serving future by value, so an inline one is copied into every
            // wrapper's frame (see `cairn_platform::stack`).
            replay::scope_write(replay::DELIVERY_INPUT.scope(
                request.payload.clone(),
                off_frame(|| async {
                    // Resolve before normalization, barrier draining, or planning.
                    // Keep teardown registration through all post-write settlement.
                    // An identity that could not be established is refused here,
                    // before anything with an effect runs.
                    let call = match replay::invoking_write_call(orch, request).await {
                        Ok(call) => call,
                        Err(unavailable) => {
                            return refused_raw_delivery(&request.payload, &unavailable.message())
                        }
                    };
                    let _registration = call.as_ref().map(|call| call.register_found(orch));
                    serve_write(orch, request, expected_hashes).await
                }),
            )),
        )
        .await
    })
}

async fn serve_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    expected_hashes: &[types::TargetHash],
) -> String {
    let delivery_input = request.payload.clone();
    let NormalizedWrite {
        payload,
        adjustments,
        refused,
    } = normalize_write(orch, request, &request.payload).await;
    let adjusted_request;
    let request = if adjustments.is_empty() {
        request
    } else {
        adjusted_request = McpCallbackRequest {
            payload,
            ..request.clone()
        };
        &adjusted_request
    };
    let report = replay::DELIVERY_INPUT
        .scope(
            delivery_input,
            serve_one_step(orch, request, expected_hashes, &refused),
        )
        .await;
    attach_adjustments(report, &adjustments)
}

/// A write's payload in the form it is carried out.
struct NormalizedWrite {
    /// The payload as normalized; the original whenever nothing was adjusted.
    payload: serde_json::Value,
    adjustments: Vec<(usize, cairn_common::adjustment::Adjustment)>,
    /// Items refused on their own, which are never planned.
    refused: Vec<ChangeFailure>,
}

/// A write whose items can each mean exactly one thing is carried out in that
/// form, and the report names what was changed on the way in. An item whose
/// keys have no single meaning is refused on its own, where the batch reaches
/// it, exactly as any other item failure is. Applying a stored preview plans
/// through this too, so it hashes exactly the items its write will plan.
async fn normalize_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
) -> NormalizedWrite {
    let mut normalized = payload.clone();
    let mut adjustments = cairn_common::change_validation::normalize_change_value(&mut normalized);
    let mut refused = Vec::new();
    if let Some(raw_items) = normalized.get("changes").cloned() {
        if let Ok(mut items) = serde_json::from_value::<
            Vec<cairn_core::internal::callback::types::ChangeItem>,
        >(raw_items)
        {
            let (mapped, failures) = orch
                .resources()
                .normalize_payloads(orch, request, &mut items)
                .await;
            let mut rewritten = !mapped.is_empty();
            adjustments.extend(mapped);
            // An item aimed at a thread's former address is carried out at its
            // current one (tenet 1517), named once on that item.
            for (index, item) in items.iter_mut().enumerate() {
                if let Some((canonical, adjustment)) =
                    canonical_thread_target(orch, request, &item.target).await
                {
                    item.target = canonical;
                    adjustments.push((index, adjustment));
                    rewritten = true;
                }
            }
            if rewritten {
                normalized["changes"] =
                    serde_json::to_value(items).expect("change items serialize");
            }
            refused = failures
                .into_iter()
                .map(|failure| types::resource_failure(failure).failure)
                .collect();
        }
    }
    NormalizedWrite {
        payload: if adjustments.is_empty() {
            payload.clone()
        } else {
            normalized
        },
        adjustments,
        refused,
    }
}

/// [`cairn_core::threads::aliases::canonical_target`] for a write item's target. A
/// `cairn:~` target is the caller's own home and always current, so only an
/// absolute or project-relative address is looked up.
async fn canonical_thread_target(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
) -> Option<(String, cairn_common::adjustment::Adjustment)> {
    let absolute = if target.starts_with("cairn://p/") {
        target.to_string()
    } else if target.starts_with("cairn:@") {
        cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db, request, target,
        )
        .await
        .ok()?
    } else {
        return None;
    };
    cairn_core::threads::aliases::canonical_target(&orch.db, &absolute).await
}

/// One write under its commit barrier, with the held commits it drained
/// settled after the store lock is released.
async fn serve_one_step(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    expected_hashes: &[types::TargetHash],
    refused: &[ChangeFailure],
) -> String {
    let mut drained = Vec::new();
    let report =
        handle_write_under_barrier(orch, request, &mut drained, expected_hashes, refused).await;
    if drained.is_empty() {
        report
    } else {
        // The store lock was released when the write returned, so the held
        // commits' remaining rungs (the origin push among them) can run now.
        attach_held_notes(
            report,
            cairn_core::internal::runs::batches::held::settle_drained(
                orch,
                drained,
                cairn_core::internal::orchestrator::BatchAdmission::FileWrite,
            )
            .await,
        )
    }
}

/// Name each adjustment under the item it was made to: in that item's applied
/// summary, or beside its failure when it did not apply. One whose item the
/// report names nowhere rides the report's own `adjustments`, and a report
/// that is not a change report carries them on the lines before it.
fn attach_adjustments(
    report: String,
    adjustments: &[(usize, cairn_common::adjustment::Adjustment)],
) -> String {
    if adjustments.is_empty() {
        return report;
    }
    let Ok(mut parsed) = serde_json::from_str::<self::types::ChangeReport>(&report) else {
        let lines: Vec<_> = adjustments.iter().map(|(_, a)| a.clone()).collect();
        return format!("{}\n\n{report}", cairn_common::adjustment::render(&lines));
    };
    for (index, adjustment) in adjustments {
        if let Some(applied) = parsed.applied.iter_mut().find(|a| a.index == *index) {
            applied.summary = cairn_common::adjustment::with_summary(
                std::mem::take(&mut applied.summary),
                std::slice::from_ref(adjustment),
            );
        } else if let Some(failure) = parsed.failures.iter_mut().find(|f| f.index == *index) {
            failure.error = format!("{}\n{adjustment}", failure.error);
        } else {
            parsed.adjustments.push(adjustment.to_string());
        }
    }
    serde_json::to_string(&parsed).unwrap_or(report)
}

/// Carry what the write's commit barrier republished in its change report.
fn attach_held_notes(report: String, notes: Vec<String>) -> String {
    match serde_json::from_str::<self::types::ChangeReport>(&report) {
        Ok(mut parsed) => {
            parsed.held_publications = notes;
            serde_json::to_string(&parsed).unwrap_or(report)
        }
        Err(_) => format!("{}\n\n{report}", notes.join("\n")),
    }
}

/// A write's report held to `room`, the final-text bytes its client delivers
/// beside this call's reminders, as the client will see it (led by its failure
/// line, [`cairn_common::delivery::change_result_text`]). A report that fits is
/// returned as it is. One that does not keeps what fits and ends on a
/// `continue:` to the write's own transcript event, whose read renders the
/// report recorded whole in the replay ledger. Reading it applies nothing, and
/// a redelivery of the call is answered from that same record, so a cut
/// report never invites the write to run again.
pub async fn fit_report_to_delivery(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    report: String,
    room: usize,
) -> String {
    let fits = cairn_common::delivery::change_result_text(&report)
        .text
        .len()
        <= room;
    if fits {
        return report;
    }
    if request.run_id.is_none() {
        // No transcript or ledger to continue in: the compact receipt, which
        // [`runless_preflight`] admitted only when it fits, is the whole answer.
        return compact_runless_report(&report);
    }
    let footer = match recorded_report_address(orch, request, &report).await {
        Ok(uri) => format!(
            "\n\n[change report cut to fit this client's tool-result limit — continue: {uri}]"
        ),
        // Recording failed outright (the database refused the write), so there
        // is no record to point at; the report says so rather than pretend.
        Err(error) => {
            log::error!("a cut write report could not be recorded: {error}");
            format!(
                "\n\n[change report cut to fit this client's tool-result limit; recording the rest failed ({error}). This write is not applied again by reading or retrying this result.]"
            )
        }
    };
    cut_report(&report, room, &footer)
}

/// Where the whole of this call's report can be read, once it is durably
/// recorded. A call matched to its provider invocation continues at that
/// invocation's transcript event, which renders the report recorded under the
/// call in the replay ledger (the first record wins, as for any delivery). A
/// call with no matched invocation records the report as its own transcript
/// event and continues there.
async fn recorded_report_address(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    report: &str,
) -> Result<String, String> {
    let db = &orch.db.local;
    // A delivery refused for an unavailable identity applied nothing and has
    // nothing to record under a call.
    let call = replay::invoking_write_call(orch, request)
        .await
        .map_err(|unavailable| {
            format!("this write's call could not be identified: {unavailable}")
        })?;
    if let Some(call) = call {
        if let Ok(None) = replay::recorded_report_checked(db, &call).await {
            replay::record_report(db, &call, report).await;
        }
        // The ledger answers only when it holds this whole result: a report
        // the call extended after recording (check summaries, republished
        // commits, adjustments) is recorded whole below instead.
        let recorded = replay::replayable_report_checked(db, &call)
            .await
            .ok()
            .flatten()
            .filter(|recorded| !replay::is_pending(recorded))
            .is_some_and(|recorded| recorded == report);
        let sequence = match recorded {
            true => preview::tool_use_event_sequence(db, call.run_id(), call.tool_use_id()).await,
            false => None,
        };
        if let Some(sequence) = sequence {
            if let Some(uri) = build_current_event_uri(db, call.run_id(), sequence).await {
                return Ok(uri);
            }
        }
    }
    let run_id = request
        .run_id
        .as_deref()
        .ok_or_else(|| "the call names no run to record it under".to_string())?;
    cairn_core::internal::messages::transcript::record_full_result(
        orch,
        run_id,
        &format!("Full report of a write whose result was cut to fit its client's tool-result limit:\n{report}"),
        serde_json::json!({ "cut_result_tool": request.tool }),
    )
    .await
}

/// Drop the last entry of the list at `key`; false when it is empty or absent.
fn pop_last(map: &mut serde_json::Map<String, serde_json::Value>, key: &str) -> bool {
    map.get_mut(key)
        .and_then(serde_json::Value::as_array_mut)
        .and_then(Vec::pop)
        .is_some()
}

/// Bytes a run-less receipt keeps of one failure's error.
const RUNLESS_ERROR_BYTES: usize = 160;
/// Bytes a run-less receipt allows a created record's address beyond its
/// target (a `/` and an id).
const RUNLESS_URI_ID_BYTES: usize = 21;
/// A run-less receipt's own frame: its braces, counts, commit status, and
/// closing note.
const RUNLESS_RECEIPT_FRAME: usize = 512;

/// A model-facing write with no run has no transcript or ledger in which to
/// continue a cut report, so its report must fit its client in compact form:
/// every item's outcome line and target, with summaries and echoes elided
/// ([`compact_runless_report`]). A batch whose compact receipt could exceed
/// `limit` is refused before any effect, naming the largest prefix that fits.
/// A request with a run is never refused here: its report continues at its
/// transcript.
pub(crate) fn runless_preflight(request: &McpCallbackRequest, limit: usize) -> Option<String> {
    if request.run_id.is_some() || !request.is_model_facing() || !is_change_tool_name(&request.tool)
    {
        return None;
    }
    let changes = request.payload.get("changes")?.as_array()?;
    let field = |item: &serde_json::Value, key: &str| {
        item.get(key)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string()
    };
    // A rename or a unified patch reports one entry per file it touches, so
    // one such change has no receipt bound to check.
    if let Some((index, item)) = changes
        .iter()
        .enumerate()
        .find(|(_, item)| RUNLESS_FANOUT_MODES.contains(&field(item, "mode").as_str()))
    {
        return Some(format!(
            "Nothing applied: change [{index}] ({} {}) reports one entry per file it touches, so its receipt has no bound under this client's {limit}-byte tool-result limit, and a call with no run has no transcript to continue a cut receipt in.",
            field(item, "target"),
            field(item, "mode"),
        ));
    }
    let mut total = RUNLESS_RECEIPT_FRAME;
    let mut fitting = 0;
    for (index, item) in changes.iter().enumerate() {
        total += runless_receipt_bound(index, &field(item, "target"), &field(item, "mode"));
        if total <= limit {
            fitting = index + 1;
        }
    }
    (total > limit).then(|| match fitting {
        0 => format!(
            "Nothing applied: change [0] ({}) alone could exceed this client's {limit}-byte tool-result limit in a receipt, and a call with no run has no transcript to continue a cut receipt in; its target is too long to write without a run.",
            changes.first().map(|item| field(item, "target")).unwrap_or_default()
        ),
        fitting => format!(
            "Nothing applied: a receipt for these {} changes could exceed this client's {limit}-byte tool-result limit, and a call with no run has no transcript to continue a cut receipt in. Split it into batches of at most {fitting} changes.",
            changes.len(),
        ),
    })
}

/// Modes whose single change reports an entry per file it touches. `revert`
/// is not among them: it must be a batch's sole change and reports one entry
/// targeting `file:`. Nor is `apply`, which refuses a call with no run before
/// any effect.
const RUNLESS_FANOUT_MODES: [&str; 2] = ["rename", "unified_patch"];

/// The longest mode name a report can carry for a change that passed
/// [`runless_preflight`]: a request's mode synonym is reported under its
/// canonical name, which can be longer.
const RUNLESS_LONGEST_MODE: &str = "replace";

/// The most one item adds to a compact run-less receipt: its entry applied
/// with a created address, or failed with its error, and its share of the
/// failure line, each as serialized.
fn runless_receipt_bound(index: usize, target: &str, mode: &str) -> usize {
    let mode = if mode.len() < RUNLESS_LONGEST_MODE.len() {
        RUNLESS_LONGEST_MODE
    } else {
        mode
    };
    let uri = format!("{target}/{}", "9".repeat(RUNLESS_URI_ID_BYTES));
    let applied = serde_json::json!({"index": index, "target": target, "mode": mode, "uri": uri});
    // A quote escapes to two bytes, the most any kept byte can cost.
    let error = "\"".repeat(RUNLESS_ERROR_BYTES);
    let failed =
        serde_json::json!({"index": index, "target": target, "mode": mode, "error": error});
    let line = format!("[{index}] {target} {mode}: {error}; ").len();
    (applied.to_string().len() + 1).max(failed.to_string().len() + 1 + line)
}

/// A run-less report in the compact form [`runless_preflight`] bounds: each
/// applied item's index, target, mode, and the address it created; each
/// failure's index, target, mode, and the head of its error; the commit's
/// status. Nothing an item did is left out, only how it was described.
fn compact_runless_report(report: &str) -> String {
    use serde_json::Value;
    let head = report.split_once("\n\n").map_or(report, |(head, _)| head);
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(head) else {
        return report.to_string();
    };
    let entry = |item: &Value, keep: &str| {
        let mut compact = serde_json::Map::new();
        for key in ["index", "target", "mode"] {
            if let Some(value) = item.get(key) {
                compact.insert(key.into(), value.clone());
            }
        }
        let target_len = item
            .get("target")
            .and_then(Value::as_str)
            .map_or(0, str::len);
        let text = item.get(keep).and_then(Value::as_str).unwrap_or_default();
        if keep == "summary" {
            let uri = text
                .split_whitespace()
                .find(|word| word.starts_with("cairn://"))
                .map(|word| word.trim_end_matches(|c: char| !c.is_ascii_alphanumeric()));
            if let Some(uri) = uri.filter(|uri| uri.len() <= target_len + RUNLESS_URI_ID_BYTES) {
                compact.insert("uri".into(), uri.into());
            }
        } else {
            let clean: String = text
                .chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .collect();
            let mut end = clean.len().min(RUNLESS_ERROR_BYTES);
            while !clean.is_char_boundary(end) {
                end -= 1;
            }
            compact.insert("error".into(), clean[..end].into());
        }
        Value::Object(compact)
    };
    let list = |key: &str, keep: &str| {
        map.get(key)
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .map(|item| entry(item, keep))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    let mut compact = serde_json::Map::new();
    compact.insert("applied".into(), list("applied", "summary").into());
    let failures = list("failures", "error");
    if !failures.is_empty() {
        compact.insert("failures".into(), failures.into());
    }
    if let Some(Value::Array(unsettled)) = map.get("unsettled") {
        compact.insert("unsettled".into(), unsettled.clone().into());
    }
    if let Some(status) = map.get("commit").and_then(|commit| commit.get("status")) {
        compact.insert("commit".into(), serde_json::json!({ "status": status }));
    }
    format!(
        "{}\n\n[change report compacted to fit this client's tool-result limit: every change's outcome and target is listed; summaries are elided]",
        Value::Object(compact)
    )
}

/// `report` cut to `room` with `footer` last. A change report keeps its
/// failures ahead of its applied items, sheds structured echoes first and then
/// items from the end of each list, and states the full counts under
/// `truncated` so the failure line still names them. Anything else is cut at a
/// line.
fn cut_report(report: &str, room: usize, footer: &str) -> String {
    use serde_json::Value;
    let fits = |text: &str| cairn_common::delivery::change_result_text(text).text.len() <= room;
    let head = report.split_once("\n\n").map_or(report, |(head, _)| head);
    if let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(head) {
        let count = |map: &serde_json::Map<String, Value>, key: &str| {
            map.get(key).and_then(Value::as_array).map_or(0, Vec::len)
        };
        let mut full = serde_json::json!({
            "applied": count(&map, "applied"),
            "failures": count(&map, "failures"),
        });
        if map.contains_key("unsettled") {
            full["unsettled"] = count(&map, "unsettled").into();
        }
        map.insert("truncated".into(), full);
        if let Some(Value::Array(applied)) = map.get_mut("applied") {
            for item in applied.iter_mut().filter_map(Value::as_object_mut) {
                item.remove("data");
            }
        }
        map.remove("target_hashes");
        let mut shed = [
            "blocking",
            "adjustments",
            "held_publications",
            "advance_pending",
        ]
        .into_iter();
        loop {
            let text = format!("{}{footer}", Value::Object(map.clone()));
            if fits(&text) {
                return text;
            }
            // Applied items go first, then the optional echoes, and failures
            // only after both: they are what the reader most needs.
            if pop_last(&mut map, "applied") {
                continue;
            }
            if let Some(key) = shed.find(|key| map.contains_key(*key)) {
                map.remove(key);
                continue;
            }
            if pop_last(&mut map, "unsettled") || pop_last(&mut map, "failures") {
                continue;
            }
            // Last, the commit keeps only its status and sha: its message (a
            // long conflict or hook error) is in the full report.
            match map.get_mut("commit").and_then(Value::as_object_mut) {
                Some(commit) if commit.contains_key("message") => {
                    commit.remove("message");
                    commit.remove("pr_number");
                }
                _ => break,
            }
        }
    }
    // Reached only for a report that is not a change report (a refusal or a
    // preparation failure, which carry no structured failure to keep). The
    // footer always lands; the structure reserved for a write keeps it within
    // room.
    let budget = room.saturating_sub(footer.len()).min(report.len());
    let mut end = budget;
    while !report.is_char_boundary(end) {
        end -= 1;
    }
    let end = report[..end]
        .rfind('\n')
        .filter(|&newline| newline > 0)
        .unwrap_or(end);
    format!("{}{footer}", &report[..end])
}

/// A parking point an integration test can put right after an optimistic
/// write's unlocked replay-ledger lookup, to make a second delivery of the
/// same call seal in exactly that window.
#[cfg(feature = "test-utils")]
pub mod test_pause {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};
    use tokio::sync::Notify;

    type Pause = (Arc<Notify>, Arc<Notify>);
    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);
    static SEAL_PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);
    static LOCK_PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);
    static LOCKED_PREPARATIONS: LazyLock<Mutex<HashMap<String, usize>>> =
        LazyLock::new(Default::default);

    type Coordinates = Vec<(String, String, String)>;
    static INTERPRETATIONS: LazyLock<Mutex<HashMap<String, Arc<Mutex<Coordinates>>>>> =
        LazyLock::new(Default::default);

    /// Observe the immutable head/base pair at each file interpretation, not
    /// merely the eventual success of a seal.
    pub struct Interpretations {
        tool_use_id: String,
        entries: Arc<Mutex<Coordinates>>,
    }

    impl Interpretations {
        pub fn coordinates(&self) -> Coordinates {
            self.entries.lock().unwrap().clone()
        }

        pub fn locked_preparations(&self) -> usize {
            LOCKED_PREPARATIONS
                .lock()
                .unwrap()
                .get(&self.tool_use_id)
                .copied()
                .unwrap_or(0)
        }
    }

    impl Drop for Interpretations {
        fn drop(&mut self) {
            INTERPRETATIONS.lock().unwrap().remove(&self.tool_use_id);
            LOCKED_PREPARATIONS
                .lock()
                .unwrap()
                .remove(&self.tool_use_id);
            LOCK_PAUSES.lock().unwrap().remove(&self.tool_use_id);
        }
    }

    pub fn observe_interpretations(tool_use_id: &str) -> Interpretations {
        let entries = Arc::new(Mutex::new(Vec::new()));
        LOCKED_PREPARATIONS
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), 0);
        INTERPRETATIONS
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), entries.clone());
        Interpretations {
            tool_use_id: tool_use_id.to_string(),
            entries,
        }
    }

    pub(super) fn interpreting(
        tool_use_id: Option<&str>,
        head: &str,
        base: &cairn_core::internal::runs::branch::PublicationBase,
    ) {
        let observer = tool_use_id.and_then(|id| INTERPRETATIONS.lock().unwrap().get(id).cloned());
        if let Some(entries) = observer {
            entries.lock().unwrap().push((
                head.to_string(),
                base.branch.clone(),
                base.commit.clone(),
            ));
        }
    }

    /// Park the next optimistic delivery of `tool_use_id` after its replay
    /// lookup. Returns `(reached, resume)`: `reached` is notified when it
    /// parks, and notifying `resume` lets it continue.
    pub fn after_replay_lookup(tool_use_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PAUSES
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), pause.clone());
        pause
    }

    /// Park after file interpretation, immediately before acquiring the seal
    /// lock. Preparation may itself need the store lock before this boundary.
    pub fn before_seal(tool_use_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        SEAL_PAUSES
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), pause.clone());
        pause
    }

    /// Park the locked attempt after preparation and before its writer guard.
    pub fn before_locked_write(tool_use_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        LOCK_PAUSES
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), pause.clone());
        pause
    }

    pub(super) async fn locking(tool_use_id: Option<&str>) {
        if let Some(id) = tool_use_id {
            if let Some(count) = LOCKED_PREPARATIONS.lock().unwrap().get_mut(id) {
                *count += 1;
            }
        }
        pause_at(&LOCK_PAUSES, tool_use_id).await;
    }

    async fn pause_at(pauses: &Mutex<HashMap<String, Pause>>, tool_use_id: Option<&str>) {
        let pause = tool_use_id.and_then(|id| pauses.lock().unwrap().remove(id));
        if let Some((reached, resume)) = pause {
            reached.notify_one();
            resume.notified().await;
        }
    }

    pub(super) async fn reached(tool_use_id: Option<&str>) {
        pause_at(&PAUSES, tool_use_id).await;
    }

    pub(super) async fn sealing(tool_use_id: Option<&str>) {
        pause_at(&SEAL_PAUSES, tool_use_id).await;
    }

    static PUBLISHED_PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> =
        LazyLock::new(Default::default);

    /// Park after the commit was published and before its ledger row is
    /// recorded: the window an aborted write would leave a landed commit with
    /// no row.
    pub fn after_publication(tool_use_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PUBLISHED_PAUSES
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), pause.clone());
        pause
    }

    pub(super) async fn published(tool_use_id: Option<&str>) {
        pause_at(&PUBLISHED_PAUSES, tool_use_id).await;
    }
}

/// How a file write serializes against other writers of its store.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteLocking {
    /// Prepare against the head read without the lock, and take the lock only
    /// to seal, with that head as the expected one. Used only for batches
    /// whose preparation has no side effects, so a seal that finds the head
    /// moved can discard everything and run again locked.
    Optimistic,
    /// Hold the lock from head resolution through the seal.
    Locked,
}

/// Whether an optimistic attempt's outcome has been checked against the
/// replay ledger under the store lock (I5).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplayEpoch {
    /// The attempt was not optimistic, so it held the lock throughout.
    Locked,
    /// Optimistic, and it ended before any locked re-check: a preparation
    /// failure, or nothing applied. Another delivery of the same call may have
    /// sealed meanwhile, so its report is not yet the answer.
    Unchecked,
    /// Optimistic, and its outcome is settled: it replayed a recorded report,
    /// re-entered locked, or sealed after its locked re-checks passed.
    Checked,
}

/// The write itself. A file write is a commit barrier on its branch: the
/// branch's held deltas are republished into `drained` under the same store
/// lock, before the head this write builds on is read.
async fn handle_write_under_barrier(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    drained: &mut Vec<cairn_core::internal::runs::batches::held::Drained>,
    expected_hashes: &[types::TargetHash],
    refused: &[ChangeFailure],
) -> String {
    let mut epoch = ReplayEpoch::Locked;
    // Off this frame: the attempt carries every preparation and sealing state
    // of the write (see `cairn_platform::stack`).
    let report = {
        let (drained, epoch) = (&mut *drained, &mut epoch);
        off_frame(move || {
            handle_write_attempt(
                orch,
                request,
                drained,
                WriteLocking::Optimistic,
                epoch,
                0,
                expected_hashes,
                refused,
            )
        })
    }
    .await;
    if epoch != ReplayEpoch::Unchecked {
        return report;
    }
    // The optimistic attempt read the replay ledger without the lock and then
    // returned before sealing. A second delivery of a call whose first
    // delivery sealed in between would otherwise report what it found on the
    // moved head — an anchor that no longer matches — instead of the recorded
    // success. Re-read the ledger under the lock; if a record appeared, the
    // locked attempt replays it.
    let call = match replay::invoking_write_call(orch, request).await {
        Ok(Some(call)) => call,
        Ok(None) => return report,
        Err(unavailable) => return refused_raw_delivery(&request.payload, &unavailable.message()),
    };
    let store = cairn_core::internal::runs::branch::resolve_store_lock(orch, request).await;
    let guard = cairn_core::internal::orchestrator::acquire_store_lock(
        orch,
        store.as_deref(),
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        "logical write transaction",
        cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
    )
    .await;
    // A ledger that cannot be read sends the write to the locked attempt,
    // whose own checked read refuses it.
    let replayed = match guard {
        Ok(_) => !matches!(
            replay::recorded_report_checked(&orch.db.local, &call).await,
            Ok(None)
        ),
        // The epoch could not be checked; the locked attempt waits for the
        // lock itself and reports a busy store if it cannot get it either.
        Err(_) => true,
    };
    drop(guard);
    if !replayed {
        return report;
    }
    let epoch = &mut epoch;
    off_frame(move || {
        handle_write_attempt(
            orch,
            request,
            drained,
            WriteLocking::Locked,
            epoch,
            0,
            expected_hashes,
            refused,
        )
    })
    .await
}

struct PreparedWrite {
    coordinate: PreparedBranch,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
}

impl PreparedWrite {
    /// Owner publications may have extended the prepared head before this
    /// writer acquired its guard. That extension still carries the prepared
    /// base, but a replacement history is not permission to skip preparation.
    async fn revalidate_locked(
        &self,
        guard: &cairn_core::internal::orchestrator::JjStoreGuard,
    ) -> Result<(), cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal>
    {
        use cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal;
        let current =
            cairn_vcs::resolve_coordinate(&self.coordinate.store, &self.coordinate.branch)
                .await
                .map_err(|error| PreparationRefusal::Unresolved {
                    coordinate: self.coordinate.branch.clone(),
                    reason: error.to_string(),
                })?;
        self.coordinate
            .revalidate_for_publication(&self.db, guard, &current)
            .await?;
        if current == self.coordinate.head_after {
            return Ok(());
        }
        let limit = std::time::Duration::from_secs(2);
        let contained = tokio::time::timeout(limit, cairn_vcs::history::contains(
            &self.coordinate.store, &self.coordinate.head_after, &current,
        )).await
            .map_err(|_| PreparationRefusal::Repository(
                format!("The locked write's indexed ancestry proof timed out after {limit:?}; no file edits were interpreted.")
            ))?
            .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
        if !contained {
            return Err(PreparationRefusal::Moved {
                what: format!(
                    "the prepared head {} was replaced by non-descendant {current}",
                    self.coordinate.head_after
                ),
            });
        }
        Ok(())
    }
}

/// Resolve the declaration before reading a moving branch name. A branchless
/// job writes directly to its integration target, not onto a second base.
/// `None` means this exact delivery already published: its ledger row, not a
/// fresh patch interpretation, owns the answer.
async fn prepare_current_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    write_call: Option<&replay::WriteCall>,
) -> Result<Option<PreparedWrite>, String> {
    let (run, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    let (branch, declared) = db
        .query_opt(
            "SELECT branch, base_branch FROM jobs WHERE id = ?1 AND project_id = ?2",
            (run.job_id.clone(), run.project_id.clone()),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the publication job is missing".to_string())?;
    let own_branch = branch
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string);
    let branch = match branch
        .filter(|name| !name.trim().is_empty())
        .or_else(|| declared.filter(|name| !name.trim().is_empty()))
    {
        Some(branch) => branch.trim().to_string(),
        None => cairn_core::internal::orchestrator::base_advance::load_project_default_branch(
            &db,
            &orch.config_dir,
            &run.project_id,
        )
        .await?
        .ok_or_else(|| "the publication project has no integration target".to_string())?,
    };
    let mut preparation = PreparationRequest::new(
        run.project_id,
        branch,
        Some(run.job_id),
        PreparationPurpose::OwnerCommit,
    );
    preparation.beside_run_batches = true;
    preparation.write_replay = write_call
        .cloned()
        .map(|call| replay::WriteReplayProbe::new(orch.db.local.clone(), call));
    let coordinate = match prepare_branch(orch, preparation).await {
        Ok(coordinate) => coordinate,
        Err(
            cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal::AlreadyPublished,
        ) => {
            // The same delivery sealed while this one waited to prepare.
            // Its existing replay row owns the answer, not another advance.
            return Ok(None);
        }
        // The job's own minted branch is gone: the same terminal refusal its
        // reads give (`branch::map_own_coordinate_error`).
        Err(cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal::Absent {
            coordinate,
        }) if own_branch.as_deref() == Some(coordinate.as_str()) => {
            return Err(
                cairn_core::internal::runs::branch::BranchRefResolutionError::OwnBranchLost { branch: coordinate }
                    .to_string(),
            );
        }
        Err(error) => return Err(error.to_string()),
    };
    Ok(Some(PreparedWrite { coordinate, db }))
}

async fn reserve_write_branch(
    orch: &Orchestrator,
    prepared: Option<&PreparedWrite>,
) -> Result<Option<cairn_core::internal::orchestrator::BranchReservation>, String> {
    let Some(prepared) = prepared else {
        return Ok(None);
    };
    orch.reserve_branches(
        &prepared.coordinate.store,
        &[prepared.coordinate.branch.as_str()],
        "logical write publication",
        cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
    )
    .await
    .map(Some)
}

fn preparation_failure(payload: &ChangePayload, error: String) -> String {
    let (index, item) = payload
        .changes
        .iter()
        .enumerate()
        .find(|(_, item)| matches!(target_family(&item.target), Ok(TargetFamily::File)))
        .expect("preparation belongs to a file write");
    change_report_json(
        Vec::new(),
        vec![build_failure(index, item, error).failure],
        None,
        payload.atomic.unwrap_or(false),
    )
}

/// Whether a batch's commit lands on a branch, and so answers to the
/// direct-to-base posture. A batch whose only commit goes to a Workspace
/// configuration store names a message for that store and touches no branch.
fn commits_to_branch(
    has_message: bool,
    preview: bool,
    has_file_targets: bool,
    store_bound: bool,
) -> bool {
    has_message && !preview && (has_file_targets || !store_bound)
}

/// One attempt at the write. An optimistic attempt that meets a moved head,
/// held work, or a replay record at its seal re-enters here locked: nothing it
/// did before that point is visible, so the locked attempt produces exactly
/// the report a fully locked write would have.
#[allow(clippy::too_many_arguments)]
async fn handle_write_attempt(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    drained: &mut Vec<cairn_core::internal::runs::batches::held::Drained>,
    locking: WriteLocking,
    epoch: &mut ReplayEpoch,
    preparation_attempt: u32,
    expected_hashes: &[types::TargetHash],
    // Items whose payload keys could not be resolved, refused where the batch
    // reaches them.
    refused: &[ChangeFailure],
) -> String {
    // Authoritative validation gate, shared with cairn-cmd's pre-flight check so
    // the contract and error text are identical everywhere. Collects every
    // blocking problem (structural shape, target/mode, and the commit_msg
    // requirement) in one pass before any typed deserialize or side effect.
    // committing is non-optional for file-target changes: file edits live only in
    // the worktree until committed, so a missing commit_msg is rejected here too.
    let validation_errors =
        cairn_common::change_validation::validate_change_value(&request.payload);
    if !validation_errors.is_empty() {
        return validation_failure_report(request, &validation_errors);
    }

    // After validation passes this deserialize is an invariant, not the
    // user-facing gate; the `Invalid payload` branch is a defensive
    // internal-error path.
    let mut payload: ChangePayload = match crate::handlers::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };
    if let Some(origin) = request.row_write_origin() {
        if !payload.changes.is_empty() {
            if let Some((index, message)) = row_origin_refusal(&payload, &origin.instrument) {
                return deny_change(&payload.changes, index, message);
            }
        }
    }

    // Resolve home-relative (`cairn:~/...`) targets to canonical up front, so
    // blocking-append classification — which runs on the raw target before the
    // dispatch that would otherwise resolve it — sees the real resource. All
    // clients forward `cairn:~/` raw, so the run's home is looked up here and
    // carried across the batch: an item that renames this run's own thread moves
    // the home the items after it name, and the record this returns is what lets
    // a failure be reported in the shorthand the caller wrote. See
    // [`home_targets`].
    let home_targets = home_targets::resolve(orch, request, &mut payload.changes).await;
    if cairn_core::internal::callback::delivery::serving_inline_child() {
        if let Some((index, message)) = inline_child_refusal(orch, &payload).await {
            return deny_change(&payload.changes, index, message);
        }
    }

    // An item refused at normalization still carries the keys that had no
    // meaning, so it is never planned: a planning error of its own would refuse
    // its valid siblings, and planned bytes of its own would publish with the
    // Workspace store group or lie beneath the library items after it.
    let refused_indices: Vec<usize> = refused.iter().map(|failure| failure.index).collect();
    let library_plan = match orch
        .resources()
        .plan_file_changes(
            orch,
            request,
            &payload.changes,
            payload.preview.unwrap_or(false),
            &refused_indices,
        )
        .await
    {
        Ok(plan) => plan,
        Err(failure) => {
            // A replayed create may now fail planning because its definition is
            // already present. Only a sealed file report supersedes that error;
            // resource-only claims retain their normal structured stall path.
            if !payload.preview.unwrap_or(false) {
                let call = match replay::invoking_write_call(orch, request).await {
                    Ok(call) => call,
                    Err(unavailable) => {
                        return refused_delivery(&payload.changes, &unavailable.message())
                    }
                };
                if let Some(call) = call {
                    let recorded =
                        match replay::replayable_report_checked(&orch.db.local, &call).await {
                            Ok(recorded) => recorded,
                            Err(error) => return refused_delivery(&payload.changes, &error),
                        };
                    if let Some(report) = recorded {
                        let parsed = serde_json::from_str::<serde_json::Value>(&report).ok();
                        if parsed
                            .as_ref()
                            .is_some_and(|report| !report["commit"].is_null())
                        {
                            return replay::answer_file_replay(
                                &orch.db.local,
                                &call,
                                &payload.changes,
                            )
                            .await;
                        }
                        // A settled store publication supersedes the error the
                        // same way: its effects already landed in the store.
                        if !replay::is_pending(&report)
                            && parsed.as_ref().is_some_and(workspace_store::published)
                        {
                            return replay::mark_as_replay(&report);
                        }
                    }
                }
            }
            return deny_change(&payload.changes, failure.index, failure.error);
        }
    };
    // Only an in-tree plan is bound to a checkout head.
    let library_plan_commit = library_plan
        .as_ref()
        .filter(|plan| plan.workspace.is_none())
        .map(|plan| plan.commit_id.clone());
    // Planner-prepared bytes per original item; the carriers that replace
    // those items only name their paths.
    let mut file_effects = file_mutations::ItemFileEffects::new();
    // A Workspace project's library effects. Their items stay resource items,
    // published together through one store transaction (see `workspace_store`).
    let mut store_plan = None;
    if let Some(plan) = library_plan {
        payload.changes = plan.changes;
        file_effects = plan.mutations;
        if plan.workspace.is_none()
            && payload.commit_msg.is_none()
            && !payload.preview.unwrap_or(false)
        {
            payload.commit_msg = Some("Edit project library definitions".to_string());
        }
        store_plan = plan.workspace;
    }
    if let Some(plan) = store_plan.as_ref() {
        // A refused item between Workspace items has no effect, so the group
        // publishes around it. An atomic batch must stop at it, which the
        // group's one publication cannot do once it landed the items after it;
        // that batch is refused on the item's own failure, before anything.
        let passable: &[usize] = if payload.atomic.unwrap_or(false) {
            &[]
        } else {
            &refused_indices
        };
        if let Some(index) = workspace_store::interleaved_index(plan, passable) {
            let error = refused
                .iter()
                .find(|failure| failure.index == index)
                .map_or_else(
                    || workspace_store::interleaved_refusal(index),
                    |failure| failure.error.clone(),
                );
            return deny_change(&payload.changes, index, error);
        }
    }

    let scratch = match scratch::Plan::resolve(orch, request, &payload.changes).await {
        Ok(plan) => plan,
        Err((index, error)) => return deny_change(&payload.changes, index, error),
    };
    let scratch_indices: Vec<_> = scratch.items.keys().copied().collect();
    let has_scratch = !scratch_indices.is_empty();
    if has_scratch
        && payload.atomic.unwrap_or(false)
        && scratch_indices.len() != payload.changes.len()
    {
        return deny_change(
            &payload.changes,
            scratch_indices[0],
            "An atomic write cannot mix node scratch with other publication stores. Send separate writes.".into(),
        );
    }
    if has_scratch && payload.atomic.unwrap_or(false) {
        if let Some(failure) = refused.first() {
            return deny_change(&payload.changes, failure.index, failure.error.clone());
        }
    }
    let has_file_targets = payload.changes.iter().enumerate().any(|(index, item)| {
        !scratch.items.contains_key(&index)
            && matches!(target_family(&item.target), Ok(TargetFamily::File))
    });
    // A file-bearing batch holds the store lock from head resolution through the
    // seal, and dispatches its resource items inside that hold. A rebase action
    // dispatched there would queue on the lock its own batch holds and never be
    // served. Refused here, before preview or any acquisition, so the preview
    // answers exactly what the apply would.
    if has_file_targets {
        if let Some(index) = rebase_item_index(&payload.changes) {
            return deny_change(
                &payload.changes,
                index,
                "Refusing cairn:~/rebase in a batch with file edits: its replay, fast-forward-from-origin and dismiss-acceptance actions take the project's version-control store lock, which this batch's file commit holds until it seals. Nothing in this batch was applied. Send the file edits with their commit_msg as one write, then the rebase as its own write: write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"replay\"}}]}).".to_string(),
            );
        }
        if let Some(index) = pr_action_item_index(&payload.changes) {
            return deny_change(
                &payload.changes,
                index,
                "Refusing a pull-request action (merge, close, refresh, publish) in a batch with file edits: it pushes or merges through the project's version-control store, whose lock this batch's file commit holds until it seals. Nothing in this batch was applied. Send the file edits with their commit_msg as one write, then the action as its own write: write({changes:[{target:\"cairn:~/create-pr\",mode:\"patch\",payload:{action:\"publish\"}}]}).".to_string(),
            );
        }
    }

    // Direct-to-base remains forbidden: a thread's commit would land on the
    // default branch with no pull request.
    if commits_to_branch(
        payload.commit_msg.is_some(),
        payload.preview.unwrap_or(false),
        has_file_targets,
        store_plan.is_some() || has_scratch,
    ) {
        if let Some(refusal) =
            cairn_core::internal::callback::commit_admission::commit_posture_refusal(
                &orch.db, request,
            )
            .await
        {
            return refusal;
        }
    }

    if let Some(result) = handle_apply_change(orch, request, &payload).await {
        return result;
    }

    // Rename items default to the preview path: a bare `mode:"rename"` call
    // computes the edit set and returns it (plus apply_uri) WITHOUT mutating, so
    // the agent never has to pass preview:true. The `mode:"apply"` round-trip
    // re-runs the stored call with preview=Some(false), which falls through to
    // the mutating path below. An explicit `preview:false` is the one-shot-apply
    // escape hatch.
    if payload.preview.is_none()
        && payload
            .changes
            .iter()
            .any(|item| item.mode == ChangeMode::Rename)
    {
        return off_frame(|| {
            preview_change(
                orch,
                request,
                &payload,
                &file_effects,
                store_plan.as_ref(),
                &scratch,
            )
        })
        .await;
    }

    if payload.preview.unwrap_or(false) {
        return off_frame(|| {
            preview_change(
                orch,
                request,
                &payload,
                &file_effects,
                store_plan.as_ref(),
                &scratch,
            )
        })
        .await;
    }

    // Targets are canonical now, and preview/apply have selected the actual
    // mutating batch. Only filing doors need shared advisory enrichment and
    // the single wait shared by the batch's filing receipts.
    let filing_batch = payload.changes.iter().any(|item| {
        item.mode == ChangeMode::Append
            && matches!(
                cairn_uri::parse_uri(&item.target),
                Some(
                    cairn_uri::CairnResource::IssueExecutions { .. }
                        | cairn_uri::CairnResource::ProjectIssues { .. }
                )
            )
    });
    let mutation = Box::pin(async move {
        log::info!(
            "change for cwd={}, {} changes",
            request.cwd,
            payload.changes.len()
        );

        // Resolve what this batch would actually DO, before any of it happens.
        //
        // Ahead of the fence on purpose. Whether a change may cross a filesystem
        // boundary and whether it may rewrite this workspace's capability set are
        // different questions with different answers, and asking them in this order
        // means an agent under `fence: ask` is refused for the real reason instead
        // of first being prompted about a host path it was never going to be
        // allowed to write. It also means `fence: allow` skips nothing: containment
        // policy relaxes containment, never authority.
        let prepared = cairn_core::internal::authorization::prepare::prepare_batch(
            orch,
            request,
            &payload.changes,
            &scratch_indices,
        )
        .await;
        // Every item's refusal is answered before any card is raised for another:
        // a batch that cannot succeed must not spend an approval on its way to
        // failing.
        for (index, outcome) in &prepared {
            match outcome {
                cairn_core::internal::authorization::prepare::Prepared::Refused(message) => {
                    return deny_change(&payload.changes, *index, message.clone());
                }
                // A target with no nameable place cannot be approved at all.
                cairn_core::internal::authorization::prepare::Prepared::Invalid(error) => {
                    return deny_change(&payload.changes, *index, format!("Refused: {error}"));
                }
                cairn_core::internal::authorization::prepare::Prepared::Authority(_) => {}
            }
        }

        // Logical namespace fence (writes). Repository-relative names are always
        // handled by the runner logical-head transaction and never joined to cwd.
        // Detect explicit host paths up front
        // and gate it BEFORE applying anything, so a suspend leaves no partial side
        // effects and the slow-path resume can safely re-drive the whole batch.
        // `allow_escape` then permits the approved escaping write(s) on the apply
        // path. Resolution is once per call:
        //   - no active run -> host-path writes refused
        //   - fence allow -> writes anywhere, no fence
        //   - fence ask/deny -> fence each escaping target; allow_escape iff any
        //     escaping target was approved.
        let allow_escape = {
            use cairn_core::internal::authorization::fence;
            use cairn_core::models::Fence;
            // Resource-only changes (cairn:// mutations, todos, return, messages)
            // never reach the filesystem, so they never touch the fence path.
            if !has_file_targets {
                false
            } else {
                match fence::resolve_run_fence(orch, request).await {
                    fence::RunFenceResolution::Ambient => false,
                    fence::RunFenceResolution::Unavailable(error) => return error,
                    fence::RunFenceResolution::Resolved(_, Fence::Allow) => true,
                    fence::RunFenceResolution::Resolved(
                        run_id,
                        fence_mode @ (Fence::Ask | Fence::Deny),
                    ) => {
                        let residence = std::path::Path::new(&request.cwd);
                        let in_sandbox = in_sandbox_write_roots(residence);
                        let mut any_escape = false;
                        for (index, item) in payload.changes.iter().enumerate() {
                            if scratch.items.contains_key(&index)
                                || !matches!(target_family(&item.target), Ok(TargetFamily::File))
                            {
                                continue;
                            }
                            if cairn_core_base::git::file_targets::resolve_logical_file_target(
                                &item.target,
                            )
                            .is_ok()
                            {
                                continue;
                            }
                            let Ok(normalized) =
                                cairn_core_base::git::file_targets::normalize_change_target(
                                    &item.target,
                                    true,
                                )
                            else {
                                continue; // invalid target — the apply path reports it
                            };
                            let Ok(full) =
                                cairn_core_base::git::file_targets::resolve_change_target(
                                    residence,
                                    &normalized,
                                    true,
                                )
                            else {
                                continue;
                            };
                            // Anything not classified as a logical target must be an
                            // explicit absolute host path. Traversal and malformed
                            // targets fail later without receiving a capability.
                            if !full.is_absolute() {
                                continue;
                            }
                            // Temp dirs + toolchain caches are in the sandbox
                            // writable set, so a structured write there is
                            // in-sandbox (parity with a shell write under `run`) and
                            // takes no prompt. Mark the escape so the apply path
                            // permits the absolute target, but don't raise the fence.
                            if cairn_core_base::git::file_targets::path_within_any(
                                &full,
                                &in_sandbox,
                            ) {
                                any_escape = true;
                                continue;
                            }
                            any_escape = true;
                            match off_frame(|| {
                                fence::raise_fence(
                                    orch,
                                    &run_id,
                                    fence_mode,
                                    request,
                                    fence::Crossing::write_outside(&full),
                                )
                            })
                            .await
                            {
                                fence::FenceDecision::Allow => {}
                                fence::FenceDecision::Deny(msg)
                                | fence::FenceDecision::Unavailable(msg) => {
                                    return deny_change(&payload.changes, index, msg);
                                }
                                fence::FenceDecision::Suspended => {
                                    return suspended_answer(
                                        &payload.changes,
                                        index,
                                        "Change suspended pending logical fence approval; resume \
                                    will continue once it is answered.",
                                    );
                                }
                            }
                        }
                        any_escape
                    }
                }
            }
        };

        // Named authority boundaries for workspace configuration.
        //
        // A workspace settings write or a workspace MCP mutation changes what every
        // FUTURE agent in this workspace can do, which is an authority question,
        // not a containment one. This used to be gated by raising the fence on
        // `~/.cairn/settings.yaml` as though it were an ordinary host path escape;
        // that prompt could only say "a file outside the project is being written",
        // when the thing the operator actually needed to decide was whether to hand
        // over a capability. The authorization service names the scope instead, and
        // the approval it produces is journaled, listable, and revocable.
        //
        // Raised before any change applies, so a suspend leaves no partial side
        // effects. Each authority-bearing section or server is adjudicated in turn;
        // a suspend re-drives the whole batch on resume, at which point the granted
        // one passes and the next unapproved one prompts.
        let authority_requests: Vec<(usize, AuthorityRequest)> = prepared
            .into_iter()
            .filter_map(|(index, outcome)| match outcome {
                cairn_core::internal::authorization::prepare::Prepared::Authority(request) => {
                    // Non-atomic queue moves own their one-item ask and return
                    // from dispatch; they must not take the batch's continuation.
                    let deferred_move = !payload.atomic.unwrap_or(false)
                        && matches!(
                            request.scope.place,
                            cairn_common::authorization::AuthorityPlace::ExecutionQueue { .. }
                        )
                        && payload.changes[index]
                            .payload
                            .as_ref()
                            .is_some_and(|p| p.get("move").is_some());
                    (!deferred_move).then_some((index, request))
                }
                // Already returned above; nothing reaches here.
                cairn_core::internal::authorization::prepare::Prepared::Invalid(_)
                | cairn_core::internal::authorization::prepare::Prepared::Refused(_) => None,
            })
            .collect();
        let had_authority_request = !authority_requests.is_empty();
        if !authority_requests.is_empty() {
            use cairn_core::internal::authorization::authority_prompt::{
                raise_authority, AuthorityGate,
            };
            let deny =
                |index: usize, msg: String| -> String { deny_change(&payload.changes, index, msg) };
            // An instrument has no one to ask and holds no grant: an approval
            // boundary is closed to it rather than raised.
            if let Some(origin) = request.row_write_origin() {
                let index = authority_requests[0].0;
                return deny(
                    index,
                    format!(
                        "Refused: a write through {} never crosses an approval boundary",
                        origin.instrument.noun()
                    ),
                );
            }
            // An authenticated principal is the one hard requirement: a grant has to
            // be attributable to someone, so a request with no resolvable run is
            // refused rather than written.
            let Some(actor) =
                cairn_core::internal::authorization::resolve_actor(orch, request).await
            else {
                let (index, first) = &authority_requests[0];
                let message = match first {
                    // A queue act is a thread's to ask for; the operator's own
                    // Position and membership actions are on the queue page.
                    first if first.requires_thread_binding() => format!(
                        "Denied: to {} is a named authority boundary, and only a run acting for a \
                     thread can ask the operator for it. The operator moves held work and starts \
                     it now from Settings → Queue.",
                        first.summary
                    ),
                    _ => "Denied: changing workspace settings or workspace MCP servers is a named \
                     authority boundary and requires an authenticated run to adjudicate. Use \
                     scope:\"project\" for the project's own .cairn/config.yaml."
                        .to_string(),
                };
                return deny(*index, message);
            };
            // The fence policy answers only "is there anyone to ask". An
            // unresolvable policy is not evidence that nobody is there — a run
            // without an execution snapshot still has an operator — so it defaults
            // to asking. Hard-denying here would make the boundary unreachable for
            // such a run even when it holds a standing grant, which is the opposite
            // of what a grant is for.
            let fence_mode = match cairn_core::internal::authorization::fence::resolve_run_fence(orch, request).await {
            cairn_core::internal::authorization::fence::RunFenceResolution::Resolved(_, mode) => mode,
            cairn_core::internal::authorization::fence::RunFenceResolution::Unavailable(error) => return error,
            cairn_core::internal::authorization::fence::RunFenceResolution::Ambient => {
                return "permission context unavailable: authority approval requires an authenticated run".to_string()
            }
        };
            for (index, authority_request) in authority_requests {
                match off_frame(|| {
                    raise_authority(
                        orch,
                        &actor,
                        fence_mode,
                        request,
                        "write",
                        &authority_request,
                    )
                })
                .await
                {
                    AuthorityGate::Allow => {}
                    AuthorityGate::Deny(msg) => return deny(index, msg),
                    AuthorityGate::Unavailable(msg) => return deny(index, msg),
                    AuthorityGate::Suspended => {
                        let marker = if payload.atomic.unwrap_or(false) {
                            "Change suspended pending authority approval because atomic:true requires the whole batch to wait; nothing applies until approval is answered."
                        } else {
                            "Change suspended pending authority approval; resume will continue once it is answered."
                        };
                        return suspended_answer(&payload.changes, index, marker);
                    }
                }
            }
        }

        // Logical namespace fence for explicit repository-host operations. Creating
        // a project initializes an arbitrary `repoPath`, attach-remote runs git on
        // the project's live repository, and export writes the project's record to
        // a local directory. They route through the same fence keyed on the target
        // path. Pure-DB project writes (rename/hide, or a create with an empty
        // repoPath) return no crossing and skip this. Raised before any change
        // applies. Resolving the crossing for attach-remote needs a DB lookup, so
        // detection is async.
        let mut project_crossing = None;
        for (index, item) in payload.changes.iter().enumerate() {
            if let Some(crossing) = orch.resources().project_write_crossing(orch, item).await {
                project_crossing = Some((index, crossing));
                break;
            }
        }
        if let Some((index, crossing)) = project_crossing {
            let repo_path = crossing.path;
            use cairn_core::internal::authorization::fence;
            use cairn_core::models::Fence;
            let deny = |msg: String| -> String { deny_change(&payload.changes, index, msg) };
            match fence::resolve_run_fence(orch, request).await {
            fence::RunFenceResolution::Resolved(_, Fence::Allow) => {}
            fence::RunFenceResolution::Resolved(run_id, fence_mode @ (Fence::Ask | Fence::Deny)) => {
                match off_frame(|| fence::raise_fence(
                    orch,
                    &run_id,
                    fence_mode,
                    request,
                    fence::Crossing::write_outside(&repo_path),
                ))
                .await
                {
                    fence::FenceDecision::Allow => {}
                    fence::FenceDecision::Deny(msg) => return deny(msg),
                    fence::FenceDecision::Unavailable(msg) => return deny(msg),
                    fence::FenceDecision::Suspended => {
                        return suspended_answer(
                            &payload.changes,
                            index,
                            "Change suspended pending logical namespace approval; resume \
                            will continue once it is answered.",
                        );
                    }
                }
            }
            fence::RunFenceResolution::Unavailable(error) => return error,
            fence::RunFenceResolution::Ambient if crossing.ambient_allowed => {}
            fence::RunFenceResolution::Ambient => return "permission context unavailable: creating a project or attaching a remote requires an authenticated run".to_string(),
        }
        }

        if let Some(delivery) = cairn_core::internal::callback::delivery::current_delivery() {
            delivery.note_items(payload.changes.len());
        }

        // Resolve the provider call before either serialization boundary: file
        // batches use the store lock, and any batch carrying a resource item also
        // claims the replay ledger itself before dispatching any effects.
        let write_call = match replay::invoking_write_call(orch, request).await {
            Ok(call) => call,
            Err(unavailable) => return refused_delivery(&payload.changes, &unavailable.message()),
        };

        // A generated draft is a new revision of its generation (it clears the
        // revision's verification and the profile shown), so it applies only
        // under this ledger's resource claim: a delivery that cannot name its own
        // call, or that rides a file batch's ledger, could be a second delivery
        // landing as a second revision.
        let draft_item = payload
            .changes
            .iter()
            .position(cairn_core::internal::orchestrator::inference_generate::scope::submits_draft);
        if let Some(index) = draft_item.filter(|_| has_file_targets || write_call.is_none()) {
            return deny_change(
                &payload.changes,
                index,
                cairn_core::internal::orchestrator::inference_generate::scope::UNGUARDED_DRAFT
                    .to_string(),
            );
        }

        // The logical coordinate and every anchor evaluation must belong to the
        // same writer epoch as publication. A locked write holds the store lock
        // from here to the seal. An optimistic one reads the head without it and
        // takes the lock only to seal, re-reading the head, the replay ledger, and
        // the branch's held work under it first (I3, I5): any of them changed, and
        // the write runs again locked. Optimistic only where nothing before the
        // seal has a side effect — every item a file edit, no host-path escape or
        // authority prompt that a second run would raise again.
        let optimistic = locking == WriteLocking::Optimistic
            && has_file_targets
            && !has_scratch
            && !allow_escape
            && !had_authority_request
            && payload
                .changes
                .iter()
                .all(|item| matches!(target_family(&item.target), Ok(TargetFamily::File)));
        if optimistic {
            *epoch = ReplayEpoch::Unchecked;
        }
        // A recorded delivery owns its sealed answer, even if the branch or its
        // declaration can no longer be prepared. It never interprets the patch again.
        if has_file_targets {
            if let Some(call) = write_call.as_ref() {
                match replay::recorded_report_checked(&orch.db.local, call).await {
                    Ok(Some(_)) => {
                        *epoch = ReplayEpoch::Checked;
                        return replay::answer_file_replay(&orch.db.local, call, &payload.changes)
                            .await;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        return refused_delivery(
                            &payload.changes,
                            &replay::Refusal::LedgerUnavailable(error).message(),
                        )
                    }
                }
            }
        }
        if has_file_targets && preparation_attempt >= PREPARATION_ATTEMPTS {
            return preparation_failure(&payload, format!(
            "Branch preparation exhausted {PREPARATION_ATTEMPTS} write attempts because its head or base kept changing; no file changes were published."
        ));
        }
        let prepared_write = if has_file_targets {
            match off_frame(|| prepare_current_write(orch, request, write_call.as_ref())).await {
                Ok(prepared) => prepared,
                Err(error) => return preparation_failure(&payload, error),
            }
        } else {
            None
        };
        if has_file_targets && prepared_write.is_none() {
            *epoch = ReplayEpoch::Checked;
            let Some(call) = write_call.as_ref() else {
                return preparation_failure(
                    &payload,
                    "A published write has no replay identity.".to_string(),
                );
            };
            return replay::answer_file_replay(&orch.db.local, call, &payload.changes).await;
        }
        let write_store = if has_file_targets {
            cairn_core::internal::runs::branch::resolve_store_lock(orch, request).await
        } else {
            None
        };
        // Immutable preparation does not reserve the branch for the whole patch
        // interpretation. Reserve only before taking the mutation guard.
        let mut write_reservation = None;
        let mut write_store_guard = if has_file_targets && !optimistic {
            #[cfg(feature = "test-utils")]
            test_pause::locking(request.tool_use_id.as_deref()).await;
            write_reservation = match reserve_write_branch(orch, prepared_write.as_ref()).await {
                Ok(reservation) => reservation,
                Err(error) => return preparation_failure(&payload, error),
            };
            let store = write_store.clone();
            match cairn_core::internal::orchestrator::acquire_store_lock(
                orch,
                store.as_deref(),
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "logical write transaction",
                cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
            )
            .await
            {
                Ok(guard) => guard,
                Err(error) => {
                    return serde_json::to_string(&empty_change_report(
                        Vec::new(),
                        vec![ChangeFailure {
                            index: 0,
                            target: payload
                                .changes
                                .first()
                                .map(|change| change.target.clone())
                                .unwrap_or_default(),
                            mode: payload
                                .changes
                                .first()
                                .map(|change| mode_name(change.mode))
                                .unwrap_or("patch")
                                .to_string(),
                            kind: "file".to_string(),
                            error,
                        }],
                        None,
                        payload.atomic.unwrap_or(false),
                        false,
                    ))
                    .unwrap_or_else(|serialize_error| serialize_error.to_string());
                }
            }
        } else {
            None
        };
        let mut store_trace = write_store_guard.as_ref().map(|guard| guard.trace());

        // The replay guard. The lookup belongs inside the store-lock epoch that the
        // matching record is written in: that is what serializes two deliveries of
        // one call against each other, so the second cannot read an empty ledger
        // while the first is still publishing.
        if has_file_targets {
            if let Some(call) = write_call.as_ref() {
                let recorded = match replay::recorded_report_checked(&orch.db.local, call).await {
                    Ok(recorded) => recorded,
                    Err(error) => {
                        return refused_delivery(
                            &payload.changes,
                            &replay::Refusal::LedgerUnavailable(error).message(),
                        )
                    }
                };
                if recorded.is_some() {
                    // The row itself now owns completion. Release the repository-wide
                    // lock before waiting on or resuming remote work for this call.
                    drop(write_store_guard);
                    drop(write_reservation);
                    *epoch = ReplayEpoch::Checked;
                    return replay::answer_file_replay(&orch.db.local, call, &payload.changes)
                        .await;
                }
            }
        }

        if let (Some(prepared), Some(guard)) = (prepared_write.as_ref(), write_store_guard.as_ref())
        {
            if let Err(error) = prepared.revalidate_locked(guard).await {
                drop(write_store_guard);
                drop(write_reservation);
                *epoch = ReplayEpoch::Checked;
                if matches!(
                    error,
                    cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal::Moved { .. }
                ) {
                    return off_frame_typed(move || handle_write_attempt(
                        orch,
                        request,
                        drained,
                        WriteLocking::Locked,
                        epoch,
                        preparation_attempt + 1,
                        expected_hashes,
                        refused,
                    ))
                    .await;
                }
                return preparation_failure(&payload, error.to_string());
            }
        }
        #[cfg(feature = "test-utils")]
        if optimistic {
            test_pause::reached(request.tool_use_id.as_deref()).await;
        }

        let revert_commit = payload.changes.first().and_then(|change| {
            (change.mode == ChangeMode::Revert).then(|| {
                change
                    .payload
                    .as_ref()
                    .and_then(|payload| payload.get("commit"))
                    .and_then(serde_json::Value::as_str)
                    .expect("validated revert carries payload.commit")
                    .to_string()
            })
        });

        let mut logical_resolution = if has_file_targets {
            match cairn_core::internal::runs::branch::resolve_current_for_read(orch, request).await
            {
                Ok(resolution) => Some(resolution),
                Err(error) => {
                    return serde_json::to_string(&empty_change_report(
                        Vec::new(),
                        vec![ChangeFailure {
                            index: 0,
                            target: payload
                                .changes
                                .first()
                                .map(|change| change.target.clone())
                                .unwrap_or_default(),
                            mode: payload
                                .changes
                                .first()
                                .map(|change| mode_name(change.mode))
                                .unwrap_or("patch")
                                .to_string(),
                            kind: "file".to_string(),
                            error: format!("Resolve authoritative logical head for write: {error}"),
                        }],
                        None,
                        payload.atomic.unwrap_or(false),
                        false,
                    ))
                    .unwrap_or_else(|serialize_error| {
                        format!(
                        "Failed to serialize logical-head resolution failure: {serialize_error}"
                    )
                    });
                }
            }
        } else {
            None
        };
        // Held work lands ahead of this write, and landing it needs the lock.
        if optimistic {
            if let Some(resolution) = logical_resolution.as_ref() {
                let held = cairn_core::internal::runs::batches::held::held_rows(
                    &orch.db.local,
                    &resolution.project_id,
                    &resolution.rev,
                )
                .await;
                if !held.is_ok_and(|rows| rows.is_empty()) {
                    *epoch = ReplayEpoch::Checked;
                    return off_frame_typed(move || {
                        handle_write_attempt(
                            orch,
                            request,
                            drained,
                            WriteLocking::Locked,
                            epoch,
                            preparation_attempt,
                            expected_hashes,
                            refused,
                        )
                    })
                    .await;
                }
            }
        }
        if !optimistic {
            if let Some(resolution) = logical_resolution.as_mut() {
                let (Some(prepared), Some(reservation), Some(guard)) = (
                    prepared_write.as_ref(),
                    write_reservation.as_ref(),
                    write_store_guard.as_ref(),
                ) else {
                    return preparation_failure(
                    &payload,
                    "Publishing held work requires the prepared coordinate and its store guard."
                        .to_string(),
                );
                };
                match off_frame(|| {
                    cairn_core::internal::runs::batches::held::drain_held_publications(
                        orch,
                        &prepared.coordinate,
                        &prepared.db,
                        reservation,
                        guard,
                        &resolution.commit_id,
                        cairn_core::internal::orchestrator::BatchAdmission::FileWrite,
                    )
                })
                .await
                {
                    Ok(drain) => {
                        drained.extend(drain.drained);
                        resolution.commit_id = drain.head;
                    }
                    Err(error) => {
                        drop(write_store_guard);
                        drop(write_reservation);
                        *epoch = ReplayEpoch::Checked;
                        if matches!(
                        error,
                        cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal::Moved { .. }
                    ) {
                        return off_frame_typed(move || handle_write_attempt(
                            orch,
                            request,
                            drained,
                            WriteLocking::Locked,
                            epoch,
                            preparation_attempt + 1,
                            expected_hashes,
                            refused,
                        ))
                        .await;
                    }
                        return preparation_failure(&payload, error.to_string());
                    }
                }
            }
        }
        let publication_base = match logical_resolution.as_ref() {
            Some(_) if prepared_write.is_some() => Some(
                cairn_core::internal::runs::branch::PublicationBase::from_prepared(
                    &prepared_write.as_ref().expect("prepared write").coordinate,
                ),
            ),
            Some(resolution) => match cairn_core::internal::runs::branch::capture_publication_base(
                orch, request, resolution,
            )
            .await
            {
                Ok(base) => Some(base),
                Err(error) => {
                    let index = payload
                        .changes
                        .iter()
                        .position(|item| {
                            matches!(target_family(&item.target), Ok(TargetFamily::File))
                        })
                        .expect("a logical resolution belongs to a file write");
                    return deny_change(&payload.changes, index, error.to_string());
                }
            },
            None => None,
        };
        if let (Some(prepared), Some(resolution), Some(base)) = (
            prepared_write.as_ref(),
            logical_resolution.as_ref(),
            publication_base.as_ref(),
        ) {
            let coordinate_matches = prepared.coordinate.branch == resolution.rev
                && prepared.coordinate.base_branch() == base.branch
                && prepared.coordinate.base_commit == base.commit;
            let coherent = if !coordinate_matches {
                false
            } else if let Some(guard) = write_store_guard.as_ref() {
                match prepared
                    .coordinate
                    .revalidate_for_publication(&prepared.db, guard, &resolution.commit_id)
                    .await
                {
                    Ok(()) => true,
                    Err(
                        cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal::Moved {
                            ..
                        },
                    ) => false,
                    Err(error) => return preparation_failure(&payload, error.to_string()),
                }
            } else {
                prepared.coordinate.head_after == resolution.commit_id
            };
            if !coherent {
                drop(write_store_guard);
                drop(write_reservation);
                *epoch = ReplayEpoch::Checked;
                return off_frame_typed(move || {
                    handle_write_attempt(
                        orch,
                        request,
                        drained,
                        WriteLocking::Locked,
                        epoch,
                        preparation_attempt + 1,
                        expected_hashes,
                        refused,
                    )
                })
                .await;
            }
        }
        #[cfg(feature = "test-utils")]
        if let (Some(resolution), Some(base)) =
            (logical_resolution.as_ref(), publication_base.as_ref())
        {
            test_pause::interpreting(request.tool_use_id.as_deref(), &resolution.commit_id, base);
        }
        // Planning and publication must use the same immutable tree. Preparation
        // may carry the branch onto a newer base; re-plan instead of publishing
        // definitions synthesized from the previous head.
        if library_plan_commit.as_ref().is_some_and(|commit| {
            logical_resolution
                .as_ref()
                .is_some_and(|resolution| &resolution.commit_id != commit)
        }) {
            drop(write_store_guard);
            drop(write_reservation);
            *epoch = ReplayEpoch::Checked;
            return off_frame_typed(move || {
                handle_write_attempt(
                    orch,
                    request,
                    drained,
                    WriteLocking::Locked,
                    epoch,
                    preparation_attempt + 1,
                    expected_hashes,
                    refused,
                )
            })
            .await;
        }
        // The same holds for the configuration store: a plan made on a store
        // commit that has since moved is re-planned, before any claim or effect.
        if let Some(plan) = store_plan.as_ref() {
            match workspace_store::current_sha(orch, &plan.project_id).await {
                Ok(sha) if sha == plan.sha => {}
                Ok(_) if preparation_attempt + 1 < PREPARATION_ATTEMPTS => {
                    drop(write_store_guard);
                    drop(write_reservation);
                    *epoch = ReplayEpoch::Checked;
                    return off_frame_typed(move || {
                        handle_write_attempt(
                            orch,
                            request,
                            drained,
                            WriteLocking::Locked,
                            epoch,
                            preparation_attempt + 1,
                            expected_hashes,
                            refused,
                        )
                    })
                    .await;
                }
                Ok(_) => {
                    return preparation_failure(
                        &payload,
                        format!(
                            "The project's Workspace configuration kept changing across \
                             {PREPARATION_ATTEMPTS} planning attempts; nothing was published."
                        ),
                    );
                }
                Err(error) => {
                    return preparation_failure(
                        &payload,
                        format!("Read the project's Workspace configuration: {error}"),
                    );
                }
            }
        }
        let mut logical_snapshot = std::collections::HashMap::new();
        if revert_commit.is_none() {
            if let Some(resolution) = logical_resolution.as_ref() {
                match logical_snapshot::load(resolution, request, &payload, allow_escape) {
                    Ok(snapshot) => logical_snapshot = snapshot,
                    Err(error) => {
                        return serde_json::to_string(&empty_change_report(
                            Vec::new(),
                            vec![ChangeFailure {
                                index: 0,
                                target: payload
                                    .changes
                                    .first()
                                    .map(|change| change.target.clone())
                                    .unwrap_or_default(),
                                mode: payload
                                    .changes
                                    .first()
                                    .map(|change| mode_name(change.mode))
                                    .unwrap_or("patch")
                                    .to_string(),
                                kind: "file".to_string(),
                                error: format!(
                                    "Read authoritative logical head for write: {error}"
                                ),
                            }],
                            None,
                            payload.atomic.unwrap_or(false),
                            false,
                        ))
                        .unwrap_or_else(|serialize_error| {
                            format!(
                            "Failed to serialize logical-head snapshot failure: {serialize_error}"
                        )
                        });
                    }
                }
            }
        }

        // Preparation may replay or adopt held work after the preview's initial
        // drift check. Validate the exact snapshot this attempt will interpret;
        // an optimistic seal retries here if that immutable head moves.
        for expected in expected_hashes.iter().filter(|hash| {
            matches!(
                hash.kind.as_str(),
                "file"
                    | "logical-tree"
                    | "resource-effects"
                    | cairn_core::internal::resource_support::values::WORKSPACE_EFFECTS_KIND
            )
        }) {
            let actual = if expected.kind == "logical-tree" {
                Ok(logical_snapshot::hash_namespace(&logical_snapshot))
            } else if expected.kind
                == cairn_core::internal::resource_support::values::WORKSPACE_EFFECTS_KIND
            {
                store_plan
                    .as_ref()
                    .map(|plan| plan.effects_hash().into())
                    .ok_or_else(|| "no Workspace configuration effects are planned".to_string())
            } else if expected.kind == "resource-effects" {
                // This attempt's own plan, so a source that moved after the
                // preview cannot publish bytes the preview never showed.
                Ok(
                    cairn_core::internal::resource_support::values::resource_file_effects_hash(
                        &file_effects,
                    )
                    .into(),
                )
            } else if expected
                .target
                .strip_prefix("file:")
                .is_some_and(|path| std::path::Path::new(path).is_absolute())
            {
                file_mutations::hash_file_target_uri(
                    std::path::Path::new(&request.cwd),
                    &expected.target,
                )
            } else {
                logical_snapshot::hash_target(&logical_snapshot, &expected.target)
            };
            if !actual.is_ok_and(|actual| actual == *expected) {
                return preparation_failure(
                    &payload,
                    format!(
                        "Preview is stale; no changes applied: {} changed before interpretation",
                        expected.target
                    ),
                );
            }
        }

        // Blocking appends (task/question collections) are deferred to the end of the
        // call and run as a single group; everything else applies first in order.
        let mut blocking_indices: Vec<usize> = payload
            .changes
            .iter()
            .enumerate()
            .filter(|(index, item)| {
                blocking_append_kind(item).is_some()
                    && !refused.iter().any(|failure| failure.index == *index)
            })
            .map(|(index, _)| index)
            .collect();
        let blocking_kind = match validate_blocking_group(&payload.changes, &blocking_indices) {
            Ok(kind) => kind,
            Err(error) => {
                let index = blocking_indices.first().copied().unwrap_or(0);
                return serde_json::to_string(&empty_change_report(
                    Vec::new(),
                    vec![ChangeFailure {
                        index,
                        target: payload
                            .changes
                            .get(index)
                            .map(|item| item.target.clone())
                            .unwrap_or_default(),
                        mode: "append".to_string(),
                        kind: "resource".to_string(),
                        error,
                    }],
                    None,
                    false,
                    false,
                ))
                .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
            }
        };
        // A resume-gate write parks its call too, so it is held to the blocking
        // group's rule: one call waits on one thing.
        let mut resume_gate_indices = Vec::new();
        for (index, item) in payload.changes.iter().enumerate() {
            if refused.iter().any(|failure| failure.index == index)
                || !matches!(target_family(&item.target), Ok(TargetFamily::Resource))
            {
                continue;
            }
            if cairn_core::internal::execution::gates::resume_gate::writes_resume_gate(orch, item)
                .await
            {
                resume_gate_indices.push(index);
            }
        }
        if let Some(error) = resume_gate_group_refusal(
            resume_gate_indices.len(),
            blocking_kind.is_some() && !blocking_indices.is_empty(),
        ) {
            let index = resume_gate_indices.first().copied().unwrap_or(0);
            let item = &payload.changes[index];
            return serde_json::to_string(&empty_change_report(
                Vec::new(),
                vec![ChangeFailure {
                    index,
                    target: item.target.clone(),
                    mode: mode_name(item.mode).to_string(),
                    kind: "resource".to_string(),
                    error,
                }],
                None,
                false,
                false,
            ))
            .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
        }

        let atomic = payload.atomic.unwrap_or(false);
        // A file-only batch has no effect before its commit, and records its row at
        // that seal. A batch carrying a resource item has effects before it, so it
        // claims its row here, before dispatching anything. For a mixed batch this
        // runs under the store lock, so the locked replay check above already saw
        // any row a previous delivery claimed.
        let has_resource_items = payload
            .changes
            .iter()
            .any(|item| matches!(target_family(&item.target), Ok(TargetFamily::Resource)));
        // A claimed write's progress: checkpointed after each resource item and at
        // its commit, stopped between items or before the commit by an operator
        // Stop, and sealed if this future is dropped before it finalizes (see
        // `replay::ResourceWriteProgress`). Every return past the claim settles it
        // through `settle_claim`.
        let mut resource_progress: Option<replay::ResourceWriteProgress> = None;
        if let Some(call) = write_call
            .as_ref()
            .filter(|_| !has_file_targets || has_resource_items || has_scratch)
        {
            // The claim is this write's first effect: from here a dropped
            // callback lets it reach its next boundary instead of aborting it.
            if !cairn_core::internal::callback::delivery::begin_delivery_effect() {
                return replay::stopped_unclaimed_report(&payload, &[], &[], atomic);
            }
            let remaining = remaining_answer_time(request);
            let answer_deadline = remaining.map(|left| tokio::time::Instant::now() + left);
            let claim = if call.is_fallback() {
                replay::write_outcome_fallback_claim(&orch.db.local, call, remaining).await
            } else {
                replay::claim_resource_call(&orch.db.local, call, remaining).await
            };
            match claim {
                replay::ResourceClaim::Claimed => {
                    resource_progress = Some(replay::ResourceWriteProgress::claimed(
                        orch, call, &payload, atomic,
                    ));
                }
                // Never a gate on the effect: the write proceeds as an
                // unidentified one would, with no confirmed record.
                replay::ResourceClaim::Unrecorded {
                    reason,
                    admitted_by_ms,
                } => {
                    log::info!(
                        "write {} proceeds without an outcome record: {reason}",
                        call.tool_use_id()
                    );
                    resource_progress = Some(replay::ResourceWriteProgress::unrecorded(
                        orch,
                        call,
                        &payload,
                        atomic,
                        admitted_by_ms,
                        answer_deadline,
                    ));
                }
                replay::ResourceClaim::Replayed(report) => return replay::mark_as_replay(&report),
                replay::ResourceClaim::Refused(refusal) => {
                    return refused_delivery(&payload.changes, &refusal.message())
                }
                replay::ResourceClaim::Stalled => {
                    return change_report_json(
                        Vec::new(),
                        vec![ChangeFailure {
                            index: 0,
                            target: payload
                                .changes
                                .first()
                                .map(|change| change.target.clone())
                                .unwrap_or_default(),
                            mode: payload
                                .changes
                                .first()
                                .map(|change| mode_name(change.mode))
                                .unwrap_or("append")
                                .to_string(),
                            kind: "replay".to_string(),
                            // A retransmission waited only what was left of its
                            // own answer bound.
                            error: call.stalled_error(replay::collision_wait(remaining)),
                        }],
                        None,
                        atomic,
                    );
                }
            }
        }
        if let Some(progress) = resource_progress.as_mut() {
            progress.exclude_branch_items(&scratch_indices);
        }
        let mut expected_scratch_seq = None;
        if let Some(expected) = expected_hashes
            .iter()
            .find(|hash| hash.kind == scratch::HASH_KIND)
        {
            if scratch.hash(None).as_ref() != Some(expected) {
                let report = preparation_failure(
                    &payload,
                    "Preview is stale; node scratch changed before interpretation".into(),
                );
                return settle_claim(&mut resource_progress, report).await;
            }
            expected_scratch_seq = scratch.head_seq();
        }
        let mut applied: Vec<AppliedChange> = Vec::new();
        let mut failures: Vec<ChangeFailure> = Vec::new();
        let mut commit: Option<CommitReport> = None;
        let mut affected_paths: Vec<String> = Vec::new();
        let mut recorded_changes = Vec::new();
        let mut logical_mutations = Vec::new();
        let mut first_file_change: Option<IndexedChange<'_>> = None;
        // create-pr artifacts stored under this batch's store guard; their pull
        // requests are synced in completion, after the guard is released.
        let mut deferred_pr_syncs: Vec<(usize, String, String, cairn_pr::actions::DeferredPrSync)> =
            Vec::new();
        let mut store_publication = workspace_store::StorePublication::default();
        // The resume-gate write this batch defers to its end, once the loop
        // reached it without refusing it.
        let mut deferred_gate: Option<usize> = None;
        let mut index = 0;

        while index < payload.changes.len() {
            let item = &payload.changes[index];

            // An item whose `cairn:~` shorthand never reached a real resource — the
            // home lookup failed, or the rename it resolved through did not apply —
            // is refused here, in the vocabulary of the shorthand the caller wrote.
            // Dispatching it would instead fail downstream against a canonical URI
            // the caller never typed, in whatever terms that dispatcher happens to
            // use. A refused item also leaves the deferred blocking group, so a
            // target that resolves to nothing is not run at the end of the call.
            if let Some(error) = home_targets.blocked(index, &applied) {
                blocking_indices.retain(|blocked| *blocked != index);
                let IndexedFailure { failure, .. } = *build_failure(index, item, error);
                if atomic {
                    return settle_claim(
                        &mut resource_progress,
                        atomic_stop_report(&payload.changes, applied, failure, commit),
                    )
                    .await;
                }
                failures.push(failure);
                index += 1;
                continue;
            }
            if let Some(failure) = refused.iter().find(|failure| failure.index == index) {
                if atomic {
                    return settle_claim(
                        &mut resource_progress,
                        atomic_stop_report(&payload.changes, applied, failure.clone(), commit),
                    )
                    .await;
                }
                failures.push(failure.clone());
                index += 1;
                continue;
            }

            if scratch.items.contains_key(&index) {
                let start = index;
                while scratch.items.contains_key(&index)
                    && !refused.iter().any(|failure| failure.index == index)
                {
                    index += 1;
                }
                let admitted: Vec<_> = (start..index).collect();
                if let Some(progress) = resource_progress.as_mut() {
                    if !progress.begin(start, &admitted, &applied, &failures) {
                        return seal_stopped_before_commit(
                            progress,
                            &deferred_pr_syncs,
                            &mut applied,
                            &failures,
                        )
                        .await;
                    }
                } else if !cairn_core::internal::callback::delivery::admit_effect(&admitted) {
                    return stop_unclaimed(
                        &payload,
                        &deferred_pr_syncs,
                        &mut applied,
                        &failures,
                        atomic,
                    )
                    .await;
                }
                let results = match scratch
                    .publish(
                        orch,
                        &admitted,
                        cairn_core::internal::node_scratch::put::PutOptions {
                            atomic,
                            dry_run: false,
                            expected_head_seq: expected_scratch_seq,
                        },
                    )
                    .await
                {
                    Ok(batch) => {
                        if expected_scratch_seq.is_some() {
                            expected_scratch_seq = Some(batch.resulting_head_seq);
                        }
                        batch.results
                    }
                    Err(error) => vec![Err(error); admitted.len()],
                };
                for (item_index, result) in admitted.iter().copied().zip(results) {
                    let item = &payload.changes[item_index];
                    match result {
                        Ok(()) => applied.push(scratch::report(item_index, item, false)),
                        Err(error) => failures.push(build_failure(item_index, item, error).failure),
                    }
                }
                if let Some(progress) = resource_progress.as_mut() {
                    progress.settled(&applied, &failures).await;
                } else {
                    note_unclaimed_settled(&admitted, &applied, &failures);
                }
                continue;
            }

            if item.mode == ChangeMode::Revert {
                first_file_change = Some(IndexedChange { index, item });
                applied.push(AppliedChange {
                    index,
                    target: item.target.clone(),
                    mode: mode_name(item.mode).to_string(),
                    kind: "file".to_string(),
                    summary: format!(
                        "Revert {}",
                        revert_commit.as_deref().expect("revert item has commit")
                    ),
                    data: None,
                });
                index += 1;
                continue;
            }

            // Rename is its own branch: its target is a file URI (so the contiguous
            // File slice below would otherwise swallow it), but the edit set is
            // computed out of band by the structural engine, not the textual file path.
            // A `cairn://` resource target with mode=rename is not a structural rename;
            // let it fall through to the resource dispatch, which rejects it through the
            // contract gate as an unsupported mutation rather than a rename-payload error.
            if item.mode == ChangeMode::Rename
                && matches!(target_family(&item.target), Ok(TargetFamily::File))
            {
                let worktree = std::path::Path::new(&request.cwd);
                let rename_result = match file_mutations::parse_rename_spec(worktree, item) {
                    Ok((_route_file, spec, new_name)) => {
                        logical_snapshot::rename_sources(&logical_snapshot, worktree).and_then(
                            |files| {
                                cairn_core::symbols::rename::compute_plan_from_files(
                                    &files, spec, &new_name,
                                )
                            },
                        )
                    }
                    Err(error) => Err(error),
                };
                match rename_result {
                    Ok(plan) => {
                        let (prepared, rename_applied, summaries) =
                            file_mutations::prepare_rename_changes(worktree, index, &plan);
                        let synthetic = [IndexedChange { index, item }];
                        match apply_prepared_logical(
                            &synthetic,
                            &prepared,
                            &summaries,
                            &logical_snapshot,
                        ) {
                            Ok(success) => {
                                if first_file_change.is_none() {
                                    first_file_change = Some(IndexedChange { index, item });
                                }
                                applied.extend(rename_applied);
                                affected_paths.extend(success.affected_paths);
                                recorded_changes.extend(success.recorded_changes);
                                apply_snapshot_mutations(
                                    &mut logical_snapshot,
                                    &success.logical_mutations,
                                );
                                logical_mutations.extend(success.logical_mutations);
                            }
                            Err(failure) => {
                                let IndexedFailure {
                                    failure,
                                    commit: failure_commit,
                                } = *failure;
                                if atomic {
                                    return settle_claim(
                                        &mut resource_progress,
                                        atomic_stop_report(
                                            &payload.changes,
                                            applied,
                                            failure,
                                            failure_commit.or(commit),
                                        ),
                                    )
                                    .await;
                                }
                                if let Some(failure_commit) = failure_commit {
                                    commit = Some(failure_commit);
                                }
                                failures.push(failure);
                            }
                        }
                    }
                    Err(error) => {
                        let IndexedFailure {
                            failure,
                            commit: failure_commit,
                        } = *build_failure(index, item, error);
                        if atomic {
                            return settle_claim(
                                &mut resource_progress,
                                atomic_stop_report(
                                    &payload.changes,
                                    applied,
                                    failure,
                                    failure_commit.or(commit),
                                ),
                            )
                            .await;
                        }
                        if let Some(failure_commit) = failure_commit {
                            commit = Some(failure_commit);
                        }
                        failures.push(failure);
                    }
                }
                index += 1;
                continue;
            }

            let family = match target_family(&item.target) {
                Ok(family) => family,
                Err(error) => {
                    let IndexedFailure {
                        failure,
                        commit: failure_commit,
                    } = *build_failure(index, item, error);
                    if atomic {
                        return settle_claim(
                            &mut resource_progress,
                            atomic_stop_report(
                                &payload.changes,
                                applied,
                                failure,
                                failure_commit.or(commit),
                            ),
                        )
                        .await;
                    }
                    if let Some(failure_commit) = failure_commit {
                        commit = Some(failure_commit);
                    }
                    failures.push(failure);
                    index += 1;
                    continue;
                }
            };

            if family == TargetFamily::Resource {
                // Blocking appends run after all other changes, as one group,
                // and so does a resume-gate write, whose admission parks the
                // call: everything else in the batch applies before it.
                if blocking_append_kind(item).is_some() {
                    index += 1;
                    continue;
                }
                if resume_gate_indices.contains(&index) {
                    deferred_gate = Some(index);
                    index += 1;
                    continue;
                }
                // Reported with the batch's one store publication: nothing of
                // it is left to dispatch, or for a Stop to land before.
                if store_publication.reported(index) {
                    index += 1;
                    continue;
                }
                #[cfg(feature = "test-utils")]
                if let Some(call) = write_call.as_ref().filter(|_| resource_progress.is_some()) {
                    replay::hold_resource_item(call, index, replay::ItemPhase::BeforeDispatch)
                        .await;
                } else if let Some(run_id) =
                    request.run_id.as_deref().filter(|_| write_call.is_none())
                {
                    replay::hold_unclaimed_resource_item(
                        run_id,
                        index,
                        replay::ItemPhase::BeforeDispatch,
                    )
                    .await;
                }
                // A batch with file targets holds its store guard through here; a
                // resource item on that store runs under it. A Workspace library
                // item is never dispatched: the first one publishes the batch's
                // whole store plan and reports every Workspace item's outcome.
                let store_item = store_plan
                    .as_ref()
                    .filter(|plan| plan.mutations.contains_key(&index));
                let admitted: Vec<usize> = match store_item {
                    Some(plan) => plan.mutations.keys().copied().collect(),
                    None => vec![index],
                };
                // A stopped write stops here, between items: an item already
                // dispatching runs to completion. Admission checks the stop and
                // marks the items running in one step, so an item a deadline
                // answer called not started never runs after it.
                if let Some(progress) = resource_progress.as_mut() {
                    if !progress.begin(index, &admitted, &applied, &failures) {
                        return seal_stopped_before_commit(
                            progress,
                            &deferred_pr_syncs,
                            &mut applied,
                            &failures,
                        )
                        .await;
                    }
                } else if !cairn_core::internal::callback::delivery::admit_effect(&admitted) {
                    // No ledger claim (the call could not be named), but the item is
                    // still an effect: its delivery's stop and abandonment hold here
                    // exactly as a claimed write's do.
                    return stop_unclaimed(
                        &payload,
                        &deferred_pr_syncs,
                        &mut applied,
                        &failures,
                        atomic,
                    )
                    .await;
                }
                let outcomes = match store_item {
                    Some(plan) => {
                        store_publication
                            .publish(
                                orch,
                                request,
                                plan,
                                &payload.changes,
                                payload.commit_msg.as_deref(),
                            )
                            .await
                    }
                    None => vec![
                        off_frame(|| {
                            orch.resources().dispatch_change(
                                orch,
                                request,
                                index,
                                item,
                                false,
                                write_store_guard.as_ref(),
                            )
                        })
                        .await,
                    ],
                };
                #[cfg(feature = "test-utils")]
                if let Some(call) = write_call.as_ref().filter(|_| resource_progress.is_some()) {
                    replay::hold_resource_item(call, index, replay::ItemPhase::AfterDispatch).await;
                }
                for dispatched in outcomes {
                    match dispatched {
                        Ok(change) => {
                            if let Some(deferral) = change.deferred_pr_sync.clone() {
                                deferred_pr_syncs.push((
                                    change.index,
                                    change.target.clone(),
                                    change.mode.clone(),
                                    deferral,
                                ));
                            }
                            applied.push(change.into());
                        }
                        Err(mut failure) => {
                            failure.error = home_targets.annotate(failure.index, failure.error);
                            let IndexedFailure {
                                failure,
                                commit: failure_commit,
                            } = *resource_failure(failure);
                            if atomic {
                                return settle_claim(
                                    &mut resource_progress,
                                    atomic_stop_report(
                                        &payload.changes,
                                        applied,
                                        failure,
                                        failure_commit.or(commit),
                                    ),
                                )
                                .await;
                            }
                            if let Some(failure_commit) = failure_commit {
                                commit = Some(failure_commit);
                            }
                            failures.push(failure);
                        }
                    }
                }
                if let Some(progress) = resource_progress.as_mut() {
                    progress.settled(&applied, &failures).await;
                } else {
                    note_unclaimed_settled(&admitted, &applied, &failures);
                }
                index += 1;
                continue;
            }

            let start = index;
            while index < payload.changes.len()
                && !scratch.items.contains_key(&index)
                && matches!(
                    target_family(&payload.changes[index].target),
                    Ok(TargetFamily::File)
                )
                && payload.changes[index].mode != ChangeMode::Rename
            {
                index += 1;
            }
            let batch = payload.changes[start..index]
                .iter()
                .enumerate()
                .map(|(offset, item)| IndexedChange {
                    index: start + offset,
                    item,
                })
                .collect::<Vec<_>>();
            let batch_results = apply_file_changes(
                request,
                &batch,
                allow_escape,
                atomic,
                &mut logical_snapshot,
                &file_effects,
            );
            for result in batch_results {
                match result {
                    Ok(success) => {
                        if first_file_change.is_none() && !success.applied.is_empty() {
                            let first_index = success.applied[0].index;
                            if let Some(change) =
                                batch.iter().find(|change| change.index == first_index)
                            {
                                first_file_change = Some(IndexedChange {
                                    index: change.index,
                                    item: change.item,
                                });
                            }
                        }
                        applied.extend(success.applied);
                        affected_paths.extend(success.affected_paths);
                        recorded_changes.extend(success.recorded_changes);
                        logical_mutations.extend(success.logical_mutations);
                    }
                    Err(failure) => {
                        let IndexedFailure {
                            failure,
                            commit: failure_commit,
                        } = *failure;
                        if atomic {
                            return settle_claim(
                                &mut resource_progress,
                                atomic_stop_report(
                                    &payload.changes,
                                    applied,
                                    failure,
                                    failure_commit.or(commit),
                                ),
                            )
                            .await;
                        }
                        if let Some(failure_commit) = failure_commit {
                            commit = Some(failure_commit);
                        }
                        failures.push(failure);
                    }
                }
            }
        }

        cairn_core::internal::execution::placement::filing::finish().await;
        for change in &mut applied {
            change.summary =
                cairn_core::internal::execution::placement::filing::resolve(&change.summary);
        }
        let first_file_change_index = first_file_change.as_ref().map(|change| change.index);
        let had_file_change = first_file_change.is_some();
        let mut publication_requirement =
            cairn_core::merge_requests::queries::PublicationRequirement::DeferredUntilPublication;
        // The publication ladder's second rung, carried out of the transaction:
        // `Err` means the commit reached the jj bookmark but not the branch ref.
        let mut export = Ok(());
        let mut ordinary_ledger_claim = replay::LedgerClaim::NotClaimed;
        if optimistic && first_file_change.is_some() {
            #[cfg(feature = "test-utils")]
            test_pause::sealing(request.tool_use_id.as_deref()).await;
            write_reservation = match reserve_write_branch(orch, prepared_write.as_ref()).await {
                Ok(reservation) => reservation,
                Err(error) => return preparation_failure(&payload, error),
            };
            let guard = match cairn_core::internal::orchestrator::acquire_store_lock(
                orch,
                write_store.as_deref(),
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "logical write transaction",
                cairn_core::internal::orchestrator::STORE_LOCK_TIMEOUT,
            )
            .await
            {
                Ok(guard) => guard,
                Err(error) => {
                    return serde_json::to_string(&empty_change_report(
                        Vec::new(),
                        vec![ChangeFailure {
                            index: 0,
                            target: payload
                                .changes
                                .first()
                                .map(|change| change.target.clone())
                                .unwrap_or_default(),
                            mode: payload
                                .changes
                                .first()
                                .map(|change| mode_name(change.mode))
                                .unwrap_or("patch")
                                .to_string(),
                            kind: "file".to_string(),
                            error,
                        }],
                        None,
                        payload.atomic.unwrap_or(false),
                        false,
                    ))
                    .unwrap_or_else(|serialize_error| serialize_error.to_string());
                }
            };
            let resolution = logical_resolution
                .as_ref()
                .expect("file writes require a resolved logical head");
            // Nothing is sealed yet, and an optimistic batch is all file items,
            // so refusing on an unreadable ledger leaves nothing applied.
            let replayed = match write_call.as_ref() {
                Some(call) => match replay::recorded_report_checked(&orch.db.local, call).await {
                    Ok(recorded) => recorded.is_some(),
                    Err(error) => {
                        return refused_delivery(
                            &payload.changes,
                            &replay::Refusal::LedgerUnavailable(error).message(),
                        )
                    }
                },
                None => false,
            };
            let head = cairn_vcs::resolve_coordinate(&resolution.repository_path, &resolution.rev)
                .await
                .ok();
            let held = cairn_core::internal::runs::batches::held::held_rows(
                &orch.db.local,
                &resolution.project_id,
                &resolution.rev,
            )
            .await;
            let base = match prepared_write.as_ref() {
                Some(prepared) => Ok(
                    cairn_core::internal::runs::branch::PublicationBase::from_prepared(
                        &prepared.coordinate,
                    ),
                ),
                None => {
                    cairn_core::internal::runs::branch::capture_publication_base(
                        orch, request, resolution,
                    )
                    .await
                }
            };
            let prepared_unchanged = match (prepared_write.as_ref(), guard.as_ref()) {
                (Some(prepared), Some(guard)) => {
                    match prepared.coordinate.revalidate(&prepared.db, guard).await {
                    Ok(()) => true,
                    Err(
                        cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal::Moved {
                            ..
                        },
                    ) => false,
                    Err(error) => return preparation_failure(&payload, error.to_string()),
                }
                }
                (Some(_), None) => false,
                (None, _) => true,
            };
            let unchanged = !replayed
                && prepared_unchanged
                && head.as_deref() == Some(resolution.commit_id.as_str())
                && base.as_ref().ok() == publication_base.as_ref()
                && held.is_ok_and(|rows| rows.is_empty());
            if !unchanged {
                log::info!(
                "logical write on `{}`: the head, base, held work, or replay ledger changed after \
                 preparation (prepared on {}, now {head:?}); writing again under the store lock",
                resolution.rev,
                resolution.commit_id
            );
                drop(guard);
                drop(write_reservation);
                *epoch = ReplayEpoch::Checked;
                return off_frame_typed(move || {
                    handle_write_attempt(
                        orch,
                        request,
                        drained,
                        WriteLocking::Locked,
                        epoch,
                        preparation_attempt + 1,
                        expected_hashes,
                        refused,
                    )
                })
                .await;
            }
            *epoch = ReplayEpoch::Checked;
            store_trace = guard.as_ref().map(|guard| guard.trace());
            write_store_guard = guard;
        }
        if let Some(first_file_change) = first_file_change {
            // Nothing is committed yet, so the commit is one more step a Stop can
            // land before, exactly like a resource item. Past this point the
            // commit is this write's effect, and a dropped callback lets it finish
            // and record its row rather than cutting it off between the two.
            if let Some(progress) = resource_progress.as_mut() {
                if !progress.committing(&applied, &failures) {
                    return seal_stopped_before_commit(
                        progress,
                        &deferred_pr_syncs,
                        &mut applied,
                        &failures,
                    )
                    .await;
                }
            } else if !cairn_core::internal::callback::delivery::admit_effect(&file_commit_indices(
                &payload.changes,
                &failures,
                &scratch_indices,
            )) {
                // Unclaimed: no row is recorded, so a file-only write stays freely
                // retryable, exactly as one that published nothing always was.
                return stop_unclaimed(
                    &payload,
                    &deferred_pr_syncs,
                    &mut applied,
                    &failures,
                    atomic,
                )
                .await;
            }
            let _seal_phase = write_store_guard
                .as_ref()
                .map(|guard| guard.phase("logical tree publication"));
            match off_frame(|| {
                finalize_file_commit(
                    orch,
                    request,
                    payload.commit_msg.as_deref(),
                    &affected_paths,
                    &recorded_changes,
                    &first_file_change,
                    logical_resolution
                        .as_ref()
                        .expect("file writes require a resolved logical head"),
                    publication_base
                        .as_ref()
                        .expect("file writes require a resolved base"),
                    prepared_write.as_ref(),
                    write_reservation.as_ref(),
                    write_store_guard.as_ref(),
                    match revert_commit.as_ref() {
                        Some(commit) => {
                            cairn_core_base::jj::ProposedPublication::Revert(commit.clone())
                        }
                        None => cairn_core_base::jj::ProposedPublication::Mutations(
                            logical_mutations.clone(),
                        ),
                    },
                    payload
                        .conflict_markers_reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|reason| !reason.is_empty()),
                )
            })
            .await
            {
                Ok(CommitOutcome::Done(mut completed)) => {
                    if revert_commit.is_some() {
                        affected_paths = completed.affected_paths.clone();
                        if let Some(report) = completed.report.as_ref() {
                            if let Some(sha) = report.sha.as_deref() {
                                match reverted_file_changes(
                                    logical_resolution.as_ref().expect("revert has resolution"),
                                    sha,
                                    &affected_paths,
                                ) {
                                    Ok(changes) => recorded_changes = changes,
                                    Err(error) => {
                                        log::warn!("Failed to build revert file ledger: {error}")
                                    }
                                }
                            }
                        }
                        if let Some(change) = applied.first_mut() {
                            change.summary = format!(
                                "Reverted {} ({} paths)",
                                revert_commit.as_deref().expect("revert has commit"),
                                affected_paths.len()
                            );
                        }
                    }
                    commit = completed.report.take();
                    export = completed.export;
                    publication_requirement = completed.publication_requirement;
                }
                Err(failure) => {
                    let IndexedFailure {
                        failure,
                        commit: failure_commit,
                    } = *failure;
                    if revert_commit.is_some() {
                        applied.retain(|change| change.index != failure.index);
                    }
                    if atomic {
                        return settle_claim(
                            &mut resource_progress,
                            atomic_stop_report(&payload.changes, applied, failure, failure_commit),
                        )
                        .await;
                    }
                    if revert_commit.is_some() {
                        applied.clear();
                    } else if let Some(failure_commit) = failure_commit {
                        commit = Some(failure_commit);
                    }
                    failures.push(failure);
                }
            }
            #[cfg(feature = "test-utils")]
            test_pause::published(request.tool_use_id.as_deref()).await;

            // Record the publication against the call that produced it, still inside
            // the epoch that published it, so a crash cannot leave a landed commit
            // with no ledger row for a later delivery to find. A claimed write
            // checkpoints its row, still behind the pending marker. An unclaimed
            // file-only one records only if it actually sealed a commit: a write that
            // published nothing has no application to suppress and should stay
            // freely retryable.
            //
            // A file-only write's items take effect here, at commit acceptance:
            // the snapshot says so before any bookkeeping, so a later ledger
            // failure cannot erase the effect from the answer.
            if resource_progress.is_none() {
                if let (Some(delivery), Some(sha)) = (
                    cairn_core::internal::callback::delivery::current_delivery(),
                    commit.as_ref().and_then(|report| report.sha.as_deref()),
                ) {
                    for change in &applied {
                        delivery.note_item(
                            change.index,
                            cairn_core::internal::callback::delivery::ItemState::Applied,
                        );
                    }
                    for failure in &failures {
                        delivery.note_item(
                            failure.index,
                            cairn_core::internal::callback::delivery::ItemState::Failed,
                        );
                    }
                    delivery.note_commit(sha);
                }
            }
            if let Some(progress) = resource_progress.as_mut() {
                progress.resolved(&applied, &failures, commit.clone()).await;
            } else if let (Some(call), Some(_)) = (
                write_call.as_ref(),
                commit.as_ref().and_then(|report| report.sha.as_ref()),
            ) {
                let report = serde_json::to_string(&empty_change_report(
                    applied.clone(),
                    failures.clone(),
                    commit.clone(),
                    !applied.is_empty() && !failures.is_empty(),
                    atomic,
                ))
                .unwrap_or_else(|error| format!("Failed to serialize change report: {error}"));
                ordinary_ledger_claim = replay::record_report(&orch.db.local, call, &report).await;
            }
            drop(_seal_phase);
        }
        // Local publication and its crash-resumable replay claim are durable. Remote
        // origin, cloud, GitHub, artifact, and check work must not serialize every
        // repository writer behind this call.
        drop(write_store_guard);
        drop(write_reservation);
        // Boxed so a resource-only write does not carry the whole completion future
        // on its poll stack.
        let completion = Box::pin(async {
            if commit
                .as_ref()
                .and_then(|report| report.sha.as_ref())
                .is_some()
            {
                for change in &recorded_changes {
                    if let Err(error) = record_agent_file_change(
                        orch,
                        request,
                        &change.path,
                        change.status,
                        change.additions,
                        change.deletions,
                        None,
                    )
                    .await
                    {
                        log::warn!("Failed to record file change: {error}");
                    }
                }
            }

            let append_commit_warning = |commit: &mut Option<CommitReport>, warning: String| {
                if let Some(report) = commit.as_mut() {
                    report.message = Some(match report.message.take() {
                        Some(message) => format!("{message}; {warning}"),
                        None => warning,
                    });
                }
            };
            // The branch the origin push below publishes, when it runs: a deferred
            // create-pr sync on that branch does not push it a second time.
            let pushed_branch = matches!(
                publication_requirement,
                cairn_core::merge_requests::queries::PublicationRequirement::RequiredForOpenPr
            )
            .then(|| {
                logical_resolution
                    .as_ref()
                    .map(|resolution| resolution.rev.clone())
            })
            .flatten();
            // The publication ladder past the store transaction: the export already ran
            // under the store lock inside it, and the origin push runs here because it is
            // network I/O that must not hold the lock. Both legs report the same way,
            // because both leave the same state behind — a commit that exists only where
            // Cairn can see it.
            let published = match (export, publication_requirement) {
            (Err(error), _) => Err(error),
            (Ok(()), cairn_core::merge_requests::queries::PublicationRequirement::RequiredForOpenPr) => {
                let _phase = store_trace.as_ref().map(|trace| trace.phase("origin push"));
                match logical_resolution.as_ref() {
                    Some(resolution) => {
                        cairn_core::internal::orchestrator::base_advance::publish_managed_branch_head(
                            orch,
                            &resolution.repository_path,
                            &resolution.rev,
                            cairn_core::internal::orchestrator::BatchAdmission::FileWrite,
                        )
                        .await
                    }
                    // Only a file change reaches a required push, and a file change
                    // cannot be prepared without a resolved logical head.
                    None => Ok(None),
                }
            }
            (
                Ok(()),
                cairn_core::merge_requests::queries::PublicationRequirement::DeferredUntilPublication,
            ) => {
                if had_file_change {
                    if let Some(trace) = &store_trace {
                        trace.deferred("origin push deferred");
                    }
                }
                Ok(None)
            }
        };
            if let Err(error) = published {
                let index = first_file_change_index.unwrap_or(0);
                let sealed_sha = commit.as_ref().and_then(|report| report.sha.clone());
                let error = super::unpublished_commit_message(
                    sealed_sha.as_deref().unwrap_or("(unknown)"),
                    &error,
                );
                failures.push(ChangeFailure {
                    index,
                    target: payload
                        .changes
                        .get(index)
                        .map(|c| c.target.clone())
                        .unwrap_or_else(|| "file:".to_string()),
                    mode: payload
                        .changes
                        .get(index)
                        .map(|c| mode_name(c.mode).to_string())
                        .unwrap_or_else(|| "patch".to_string()),
                    kind: "publication".to_string(),
                    error: error.clone(),
                });
                // The branch these pull requests present did not reach origin, so
                // none of them is synced, and none is pushed again here.
                for (index, target, mode, deferral) in &deferred_pr_syncs {
                    settle_deferred_pr_sync(&mut applied, *index, "pull request not synced");
                    failures.push(ChangeFailure {
                        index: *index,
                        target: target.clone(),
                        mode: mode.clone(),
                        kind: "resource".to_string(),
                        error: format!(
                            "The create-pr artifact (version {}) was stored, but its pull request \
                         was not synced: this write's branch push failed first (see the \
                         publication failure). Patch the artifact with action:\"publish\" once \
                         the push can succeed.",
                            deferral.version
                        ),
                    });
                }
                commit = Some(CommitReport {
                    branch: commit.as_ref().and_then(|report| report.branch.clone()),
                    status: "sealed locally; unpublished".to_string(),
                    sha: sealed_sha,
                    pr_number: commit.as_ref().and_then(|report| report.pr_number),
                    message: Some(error),
                });
                let report = change_report_json(applied, failures, commit, atomic);
                // The ledger recorded `committed` inside the store lock, before the
                // export and push could say otherwise. Correct it here or a redelivery of
                // this same call is answered, durably, with a success that did not happen.
                if let (Some(call), replay::LedgerClaim::Claimed) =
                    (write_call.as_ref(), ordinary_ledger_claim)
                {
                    replay::finalize_report(&orch.db.local, call, &report).await;
                }
                return settle_claim(&mut resource_progress, report).await;
            }
            // No store guard or branch reservation is held from here on.
            let pushed_head = published.ok().flatten();
            let pushed =
                pushed_branch
                    .as_deref()
                    .map(|branch| cairn_pr::actions::PublishedBranch {
                        branch,
                        head: pushed_head.as_deref(),
                    });
            for (index, target, mode, deferral) in &deferred_pr_syncs {
                use cairn_pr::actions::DeferredPrSyncOutcome;
                match cairn_pr::actions::complete_deferred_pr_sync(orch, deferral, pushed).await {
                    Ok(DeferredPrSyncOutcome::Synced {
                        submission,
                        unfollowed,
                    }) => {
                        let line = submission.as_ref().and_then(
                            cairn_core::merge_requests::submission::SubmitOutcome::reply_line,
                        );
                        let unfollowed = unfollowed.map(|why| format!("A newer create-pr {why}"));
                        let summary = std::iter::once(
                            "pull request synced after this write released its store lock"
                                .to_string(),
                        )
                        .chain(line)
                        .chain(unfollowed)
                        .collect::<Vec<_>>()
                        .join(". ");
                        settle_deferred_pr_sync(&mut applied, *index, &summary)
                    }
                    Ok(DeferredPrSyncOutcome::NoPullRequest) => {
                        settle_deferred_pr_sync(&mut applied, *index, "no pull request to sync yet")
                    }
                    Ok(DeferredPrSyncOutcome::Superseded { by_version }) => {
                        settle_deferred_pr_sync(
                            &mut applied,
                            *index,
                            &format!("pull request sync left to the newer version {by_version}"),
                        )
                    }
                    Ok(DeferredPrSyncOutcome::Held { reply }) => {
                        settle_deferred_pr_sync(&mut applied, *index, &reply)
                    }
                    Err(error) => {
                        settle_deferred_pr_sync(&mut applied, *index, "pull request not synced");
                        failures.push(ChangeFailure {
                            index: *index,
                            target: target.clone(),
                            mode: mode.clone(),
                            kind: "resource".to_string(),
                            error: format!(
                                "The create-pr artifact (version {}) was stored, but its pull \
                             request was not synced: {error}",
                                deferral.version
                            ),
                        });
                    }
                }
            }

            if let (Some(resolution), Some(new_tip)) = (
                logical_resolution.as_ref(),
                commit.as_ref().and_then(|report| report.sha.as_deref()),
            ) {
                let sync_failures =
                    cairn_core::internal::dev_instances::sync_live_branch_instances(
                        orch,
                        &resolution.project_id,
                        &resolution.rev,
                        new_tip,
                    )
                    .await;
                if !sync_failures.is_empty() {
                    append_commit_warning(
                &mut commit,
                format!(
                    "live dev instance sync blocked ({} instance(s)); the owner received a blocking notice",
                    sync_failures.len()
                ),
            );
                }
            }

            // when:write check runner: a write that sealed a source-touching commit
            // fires the affected when:write checks against that sealed commit, streams
            // their output live into this tool's transcript, and appends a compact
            // pass/fail line to the change report — or a pending line once the bounded
            // inline wait elapses, with the wave finishing in the background. Gated on
            // an actual file change that produced a real commit sha — a
            // cairn://-resource-only write has no file change and never triggers.
            let sealed_sha = commit.as_ref().and_then(|report| report.sha.clone());
            let check_summary: Option<String> = if let (true, Some(sealed_sha)) =
                (had_file_change, sealed_sha.as_deref())
            {
                let run_context = cairn_core_base::run_context::lookup_run(&orch.db.local, request)
                    .await
                    .ok();
                // The wave is keyed by the call the ledger is keyed by, so
                // the two never name different calls.
                let tool_use_id = write_call
                    .as_ref()
                    .map(|call| call.tool_use_id().to_string())
                    .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                // This write sealed a source-touching commit → the branch advanced.
                // Cancel any in-flight when:review suite for this job so the write-cadence
                // checks below and the agent's next manual run inherit the freed CPU
                // rather than competing with a dying suite. See
                // cancel_stale_review_on_branch_advance for the rationale and job-id scoping.
                if let Some(ctx) = run_context.as_ref() {
                    cairn_core::internal::execution::checks::cancel_stale_review_on_branch_advance(
                        orch,
                        &ctx.job_id,
                        cairn_core::internal::execution::checks::BranchAdvance::Commit,
                    )
                    .await;
                }
                // `logical_resolution` was resolved before this write applied, so its
                // commit is the parent; the wave evaluates the commit just sealed.
                let target = match logical_resolution.as_ref() {
                    Some(branch) => {
                        cairn_core::internal::execution::checks::WriteCheckTarget::Sealed {
                            branch,
                            commit: sealed_sha,
                        }
                    }
                    None => cairn_core::internal::execution::checks::WriteCheckTarget::CurrentHead,
                };
                off_frame(|| {
                    cairn_core::internal::execution::checks::run_write_checks_after_seal(
                        orch,
                        run_context.as_ref(),
                        &request.cwd,
                        &tool_use_id,
                        target,
                    )
                })
                .await
            } else {
                None
            };

            let mut report = empty_change_report(applied, failures, commit, false, atomic);
            report.partial_success = !report.applied.is_empty() && !report.failures.is_empty();
            if report.commit.is_some() {
                report.advance_pending = prepared_write
                    .as_ref()
                    .and_then(|prepared| prepared.coordinate.advance_pending.clone());
            }
            // From here the carrier settles the row itself: the blocking group
            // through its own checkpoints, everything else just below.
            if let Some(progress) = resource_progress.as_mut() {
                progress.disarm();
            }
            let mut blocking_checkpointed = false;
            // The group is an effect too, and may be this delivery's first: it is
            // admitted like any item. A stopped write (a deadline, an operator
            // Stop, a dropped transport) or an abandoned one starts none of it,
            // and its report says so.
            let blocking_group = blocking_kind.filter(|_| !blocking_indices.is_empty());
            let blocking_admitted = blocking_group.is_some()
                && cairn_core::internal::callback::delivery::admit_effect(&blocking_indices);
            if blocking_group.is_some() && !blocking_admitted {
                for &index in &blocking_indices {
                    let item = &payload.changes[index];
                    report.unsettled.push(types::UnsettledChange {
                        index,
                        target: item.target.clone(),
                        mode: types::mode_name(item.mode).to_string(),
                        state: cairn_core::internal::callback::delivery::ItemState::NotStarted,
                        note: replay::NOT_REACHED.to_string(),
                    });
                }
            }
            if let Some(kind) = blocking_group.filter(|_| blocking_admitted) {
                let mut blocking_request = request.clone();
                // Questions and child tasks link to the call the ledger is keyed
                // by, and to no call when this delivery has none.
                blocking_request.tool_use_id = write_call
                    .as_ref()
                    .map(|call| call.tool_use_id().to_string());
                let checkpoint = if let Some(call) = write_call.as_ref() {
                    let outer = append_check_summary(
                        serde_json::to_string(&report).expect("write report serializes"),
                        &check_summary,
                    );
                    if resource_progress.is_some() {
                        // This delivery holds the resource claim, and its per-item
                        // checkpoints already follow the marker: update behind it.
                        replay::update_blocking_checkpoint(
                            &orch.db.local,
                            call,
                            replay::LedgerClaim::NotClaimed,
                            &outer,
                        )
                        .await
                    } else {
                        replay::checkpoint_blocking_report(
                            &orch.db.local,
                            call,
                            ordinary_ledger_claim,
                            &outer,
                        )
                        .await
                    }
                } else {
                    Ok(())
                };
                match checkpoint {
                    Ok(()) => {
                        blocking_checkpointed = write_call.is_some();
                        // The group's appends are dispatched together. Each
                        // producer marks what it created applied before it
                        // waits for a result: waiting is not failing.
                        let delivery = cairn_core::internal::callback::delivery::current_delivery();
                        if let Some(delivery) = delivery.as_ref() {
                            delivery.note_items(payload.changes.len());
                            delivery.note_dispatched(&blocking_indices);
                        }
                        let outcome = orch
                            .resources()
                            .run_blocking_group(
                                orch,
                                &blocking_request,
                                &payload.changes,
                                &blocking_indices,
                                kind,
                            )
                            .await;
                        if let Some(delivery) = delivery.as_ref() {
                            use cairn_core::internal::callback::delivery::ItemState;
                            for applied in &outcome.applied {
                                delivery.note_item(applied.index, ItemState::Applied);
                            }
                            for (index, _) in &outcome.failures {
                                delivery.note_item(*index, ItemState::Failed);
                            }
                            // The group returned, so nothing of it still runs;
                            // an append it neither listed nor marked cannot be
                            // vouched for.
                            let snapshot = delivery.snapshot();
                            for &index in &blocking_indices {
                                if snapshot.items.get(index) == Some(&ItemState::Running) {
                                    delivery.note_item(index, ItemState::Unconfirmed);
                                }
                            }
                            delivery.note_returned();
                        }
                        let lists_effects =
                            !outcome.applied.is_empty() || !outcome.failures.is_empty();
                        for applied in outcome.applied {
                            let item = &payload.changes[applied.index];
                            report.applied.push(AppliedChange {
                                index: applied.index,
                                target: item.target.clone(),
                                mode: types::mode_name(item.mode).to_string(),
                                kind: "resource".to_string(),
                                summary: applied.summary,
                                data: Some(applied.data),
                            });
                        }
                        for (index, error) in outcome.failures {
                            let IndexedFailure { failure, .. } =
                                *build_failure(index, &payload.changes[index], error);
                            report.failures.push(failure);
                        }
                        report.partial_success =
                            !report.applied.is_empty() && !report.failures.is_empty();
                        // The checkpoint above was taken before the group created
                        // anything. Re-save it so the report a parked parent resumes
                        // into, and the one a redelivery replays, list the tasks this
                        // call created even if the final report is never written.
                        if let (Some(call), true) = (write_call.as_ref(), lists_effects) {
                            let outer = append_check_summary(
                                serde_json::to_string(&report).expect("write report serializes"),
                                &check_summary,
                            );
                            if let Err(error) = replay::update_blocking_checkpoint(
                                &orch.db.local,
                                call,
                                ordinary_ledger_claim,
                                &outer,
                            )
                            .await
                            {
                                log::warn!("{error}");
                            }
                        }
                        report.blocking = outcome.blocking;
                    }
                    Err(error) => {
                        for &index in &blocking_indices {
                            let IndexedFailure { failure, .. } =
                                *build_failure(index, &payload.changes[index], error.clone());
                            report.failures.push(failure);
                        }
                        report.partial_success =
                            !report.applied.is_empty() && !report.failures.is_empty();
                    }
                }
            }
            // The resume-gate write runs last, after everything else in the
            // batch applied (the group check above refused a second gate or a
            // blocking group beside it). Its admission parks the call before
            // its version is published; the call's result is the hand-off,
            // and the gate owner's answer lands on the same call.
            if let Some(gate_index) = deferred_gate {
                let item = &payload.changes[gate_index];
                if cairn_core::internal::callback::delivery::admit_effect(&[gate_index]) {
                    let mut gate_request = request.clone();
                    gate_request.tool_use_id = write_call
                        .as_ref()
                        .map(|call| call.tool_use_id().to_string());
                    let delivery = cairn_core::internal::callback::delivery::current_delivery();
                    if let Some(delivery) = delivery.as_ref() {
                        delivery.note_items(payload.changes.len());
                        delivery.note_dispatched(&[gate_index]);
                    }
                    let dispatched = off_frame(|| {
                        orch.resources().dispatch_change(
                            orch,
                            &gate_request,
                            gate_index,
                            item,
                            false,
                            None,
                        )
                    })
                    .await;
                    match dispatched {
                        Ok(change) => {
                            if let Some(delivery) = delivery.as_ref() {
                                delivery.note_item(
                                    gate_index,
                                    cairn_core::internal::callback::delivery::ItemState::Applied,
                                );
                            }
                            if let Some(gate) = change.resume_gate.clone() {
                                report.blocking = Some(
                                    cairn_core::internal::resource_support::blocking::BlockingResult {
                                        text: cairn_core::internal::execution::gates::resume_gate::RESUME_GATE_SUSPENDED_MARKER
                                            .to_string(),
                                        artifact_uri: Some(gate.artifact_uri),
                                        answers: None,
                                    },
                                );
                            }
                            report.applied.push(change.into());
                        }
                        Err(mut failure) => {
                            if let Some(delivery) = delivery.as_ref() {
                                delivery.note_item(
                                    gate_index,
                                    cairn_core::internal::callback::delivery::ItemState::Failed,
                                );
                            }
                            failure.error = home_targets.annotate(failure.index, failure.error);
                            let IndexedFailure { failure, .. } = *resource_failure(failure);
                            report.failures.push(failure);
                        }
                    }
                    report.partial_success =
                        !report.applied.is_empty() && !report.failures.is_empty();
                } else {
                    report.unsettled.push(types::UnsettledChange {
                        index: gate_index,
                        target: item.target.clone(),
                        mode: types::mode_name(item.mode).to_string(),
                        state: cairn_core::internal::callback::delivery::ItemState::NotStarted,
                        note: replay::NOT_REACHED.to_string(),
                    });
                }
            }
            let result = append_check_summary(
                serde_json::to_string(&report)
                    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}")),
                &check_summary,
            );
            if resource_progress.is_some() {
                return settle_claim(&mut resource_progress, result).await;
            }
            if ordinary_ledger_claim == replay::LedgerClaim::Claimed || blocking_checkpointed {
                replay::finalize_report(
                    &orch.db.local,
                    write_call.as_ref().expect("guarded write call"),
                    &result,
                )
                .await;
            }
            result
        });
        completion.await
    });
    if filing_batch {
        cairn_core::internal::execution::placement::filing::scope(mutation).await
    } else {
        mutation.await
    }
}

#[cfg(test)]
mod resume_gate_group_tests {
    /// Ordinary items ride beside one resume-gate write; a second gate or a
    /// blocking append does not.
    #[test]
    fn a_gate_shares_its_call_only_with_items_that_do_not_wait() {
        assert_eq!(super::resume_gate_group_refusal(0, true), None);
        assert_eq!(super::resume_gate_group_refusal(1, false), None);
        assert!(super::resume_gate_group_refusal(1, true).is_some());
        assert!(super::resume_gate_group_refusal(2, false).is_some());
    }
}

/// Why a batch carrying `gates` resume-gate writes cannot run, if it cannot.
/// A resume-gate write parks its call, and one call waits on one thing: a
/// batch carries at most one, and none beside a blocking append
/// (`with_blocking`), which waits too. Ordinary items beside it apply first;
/// the gate write runs last.
fn resume_gate_group_refusal(gates: usize, with_blocking: bool) -> Option<String> {
    if gates > 1 {
        return Some(
            "Only one resume-gate artifact write is supported per change call: each one waits for its gate owner's answer, and one call waits on one thing. Send each as its own write. Nothing was applied."
                .to_string(),
        );
    }
    (gates == 1 && with_blocking).then(|| {
        "Cannot write a resume-gate artifact beside a task, call, question, or waiting request append in one change call: the artifact write waits for its gate owner's answer, and one call waits on one thing. Send them as separate writes. Nothing was applied."
            .to_string()
    })
}

/// What is left of the call's answer bound: the most a best-effort step on
/// the write's own path may spend. `None` for an unbounded call.
fn remaining_answer_time(request: &McpCallbackRequest) -> Option<std::time::Duration> {
    use cairn_common::callback_contract::{effective_answer_bound, HostAnswerBound};
    match effective_answer_bound(request) {
        HostAnswerBound::Bounded(bound) => {
            let elapsed = cairn_core::internal::callback::delivery::current_delivery()
                .and_then(|delivery| delivery.elapsed())
                .unwrap_or_default();
            Some(bound.saturating_sub(elapsed))
        }
        HostAnswerBound::Unbounded => None,
    }
}

/// An item dispatched by a write holding no ledger claim has returned: copy
/// what it did into the delivery's snapshot, as a claimed write's progress
/// does, so an answer composed from the snapshot never calls it not started.
fn note_unclaimed_settled(
    dispatched: &[usize],
    applied: &[AppliedChange],
    failures: &[ChangeFailure],
) {
    use cairn_core::internal::callback::delivery::ItemState;
    let Some(delivery) = cairn_core::internal::callback::delivery::current_delivery() else {
        return;
    };
    for change in applied
        .iter()
        .filter(|change| dispatched.contains(&change.index))
    {
        delivery.note_item(change.index, ItemState::Applied);
        delivery.note_detail(change.index, &change.summary);
    }
    for failure in failures
        .iter()
        .filter(|failure| dispatched.contains(&failure.index))
    {
        delivery.note_item(failure.index, ItemState::Failed);
    }
}

/// The items a write's commit takes effect for: its file items that did not
/// already fail.
fn file_commit_indices(
    changes: &[cairn_core::internal::callback::types::ChangeItem],
    failures: &[ChangeFailure],
    scratch_indices: &[usize],
) -> Vec<usize> {
    changes
        .iter()
        .enumerate()
        .filter(|(index, item)| {
            matches!(target_family(&item.target), Ok(TargetFamily::File))
                && !scratch_indices.contains(index)
                && !failures.iter().any(|failure| failure.index == *index)
        })
        .map(|(index, _)| index)
        .collect()
}

/// Settle the replay row this delivery claimed, if it holds one, with the
/// report it is about to return. Every return past the claim comes through
/// here: a claimed row left to the carrier's drop would be sealed as if the
/// write had been stopped.
async fn settle_claim(
    progress: &mut Option<replay::ResourceWriteProgress>,
    report: String,
) -> String {
    let report = cairn_core::internal::execution::placement::filing::resolve_report(report).await;
    if let Some(progress) = progress.as_mut() {
        progress.finish(&report).await;
    }
    report
}

/// Seal a claimed write that a Stop reached before its commit. A create-pr
/// artifact it stored keeps its version, but its deferred pull-request sync
/// never runs, and its summary says so.
async fn seal_stopped_before_commit(
    progress: &mut replay::ResourceWriteProgress,
    deferred_pr_syncs: &[(usize, String, String, cairn_pr::actions::DeferredPrSync)],
    applied: &mut [AppliedChange],
    failures: &[ChangeFailure],
) -> String {
    for (index, ..) in deferred_pr_syncs {
        settle_deferred_pr_sync(
            applied,
            *index,
            "pull request not synced: the write was stopped before its commit",
        );
    }
    cairn_core::internal::execution::placement::filing::finish().await;
    for change in applied.iter_mut() {
        change.summary =
            cairn_core::internal::execution::placement::filing::resolve(&change.summary);
    }
    progress.seal_stopped(applied, failures).await
}

/// Stop a write holding no ledger claim at a boundary, the way
/// [`seal_stopped_before_commit`] stops a claimed one, recording nothing: its
/// deferred pull-request syncs never run, and its report lists what it
/// dispatched.
async fn stop_unclaimed(
    payload: &ChangePayload,
    deferred_pr_syncs: &[(usize, String, String, cairn_pr::actions::DeferredPrSync)],
    applied: &mut [AppliedChange],
    failures: &[ChangeFailure],
    atomic: bool,
) -> String {
    for (index, ..) in deferred_pr_syncs {
        settle_deferred_pr_sync(
            applied,
            *index,
            "pull request not synced: the write was stopped before its commit",
        );
    }
    cairn_core::internal::execution::placement::filing::finish().await;
    for change in applied.iter_mut() {
        change.summary =
            cairn_core::internal::execution::placement::filing::resolve(&change.summary);
    }
    replay::stopped_unclaimed_report(payload, applied, failures, atomic)
}

/// Replace a deferred create-pr item's pending marker with what its sync did.
fn settle_deferred_pr_sync(applied: &mut [AppliedChange], index: usize, outcome: &str) {
    if let Some(change) = applied.iter_mut().find(|change| change.index == index) {
        change.summary = change
            .summary
            .replace(cairn_pr::actions::DEFERRED_PR_SYNC_PENDING, outcome);
    }
}

/// What a fenced `write` may target by absolute path without a prompt: what a
/// shell write under `run` may write, excluding process-only grants. That is the
/// static carve-outs, plus `residence` when it is a job's own directory under
/// the scratch root, which a host spawn is granted as its `TMPDIR`. The rest of
/// the scratch root is refused by the fence.
fn in_sandbox_write_roots(residence: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut roots = cairn_core_base::services::sandbox::default_direct_write_extra();
    // Strictly beneath the root: the root itself is no job's.
    if residence
        .parent()
        .is_some_and(cairn_core_base::services::sandbox::scratch_refusal::is_scratch_root_write)
    {
        roots.push(residence.to_path_buf());
    }
    roots
}

#[cfg(test)]
mod pr_action_item_tests {
    use super::pr_action_item_index;
    use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
    use serde_json::json;

    fn item(target: &str, mode: ChangeMode, payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode,
            payload: Some(payload),
        }
    }

    #[test]
    fn only_an_artifact_patch_carrying_action_is_a_pull_request_action() {
        let artifact = "cairn://p/chg/1/1/builder/create-pr";
        let changes = [
            item(
                "file:a.txt",
                ChangeMode::Patch,
                json!({"old_string": "a", "new_string": "b"}),
            ),
            item(
                artifact,
                ChangeMode::Create,
                json!({"title": "T", "body": "B"}),
            ),
            item(artifact, ChangeMode::Patch, json!({"title": "T2"})),
            item(
                "cairn://p/chg/1/1/builder/rebase",
                ChangeMode::Patch,
                json!({"action": "replay"}),
            ),
            item(artifact, ChangeMode::Patch, json!({"action": "publish"})),
        ];
        assert_eq!(pr_action_item_index(&changes), Some(4));
        assert_eq!(pr_action_item_index(&changes[..4]), None);
    }
}

#[cfg(test)]
mod in_sandbox_write_tests {
    use super::in_sandbox_write_roots;
    use cairn_core_base::git::file_targets::path_within_any;

    #[test]
    #[cfg(target_os = "macos")]
    fn metal_cache_absolute_targets_and_aliases_are_not_in_sandbox() {
        let leaf = cairn_core_base::services::sandbox::account_metal_cache_grant().unwrap();
        let roots = in_sandbox_write_roots(std::path::Path::new("/project/wt"));
        let target = leaf.join("cairn-absent-classifier-test/deeper/data");
        assert!(!path_within_any(&target, &roots));
        if let Ok(suffix) = target.strip_prefix("/private/var") {
            assert!(!path_within_any(
                &std::path::Path::new("/var").join(suffix),
                &roots
            ));
        }
        let alias = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(leaf.parent().unwrap(), alias.path().join("cache")).unwrap();
        assert!(!path_within_any(
            &alias
                .path()
                .join("cache/com.apple.metal/cairn-absent-classifier-test/data"),
            &roots,
        ));
    }

    #[test]
    fn a_jobs_own_scratch_dir_is_in_sandbox_and_its_siblings_are_not() {
        let root = cairn_common::scratch::scratch_root();
        // A job's directory exists before anything writes into it, and the
        // classification resolves a target through its existing ancestors.
        let own = root.join(format!("P.1.1.builder-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&own).unwrap();
        let roots = in_sandbox_write_roots(&own);
        assert!(path_within_any(&own.join("notes.md"), &roots));
        assert!(!roots.contains(&root));
        assert!(!roots.contains(&root.join("triome-45-measure")));

        // A cwd that is the root itself, or no scratch dir at all, adds nothing.
        assert_eq!(
            in_sandbox_write_roots(&root),
            cairn_core_base::services::sandbox::default_direct_write_extra()
        );
        assert_eq!(
            in_sandbox_write_roots(std::path::Path::new("/project/live")),
            cairn_core_base::services::sandbox::default_direct_write_extra()
        );
    }
}

#[cfg(test)]
mod change_preview_tests {
    use super::file_mutations::{
        hash_file_target, prepare_file_changes_with_snapshot, sha256_hex, PreparedChange,
    };
    use super::preview::find_change_preview_in_assistant_rows;
    use super::*;
    use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};

    #[derive(Default)]
    struct SnapshotFixture {
        files: super::logical_snapshot::LogicalSnapshot,
        effects: super::file_mutations::ItemFileEffects,
    }

    impl SnapshotFixture {
        fn insert(&mut self, path: &str, content: impl AsRef<[u8]>) {
            self.files
                .insert(format!("file:{path}"), Some(content.as_ref().to_vec()));
        }

        fn prepare(
            &self,
            changes: &[IndexedChange<'_>],
        ) -> super::types::IndexedResult<super::file_mutations::PreparedFileChanges> {
            prepare_file_changes_with_snapshot(
                std::path::Path::new("unmaterialized-preview"),
                changes,
                false,
                self.files.clone(),
                &self.effects,
            )
        }
    }

    fn written(change: &PreparedChange) -> &str {
        match change {
            PreparedChange::Write { content, .. } => std::str::from_utf8(content).unwrap(),
            PreparedChange::Delete { .. } => panic!("expected write"),
        }
    }

    /// Text modes decode at their own boundary; replacing or deleting a
    /// non-UTF-8 file never decodes it.
    #[test]
    fn binary_files_are_replaced_and_deleted_without_decoding() {
        let binary = [0xff_u8, 0x00, 0xfe];
        let mut snapshot = SnapshotFixture::default();
        snapshot.insert("asset.bin", binary);
        let delete = ChangeItem {
            target: "file:asset.bin".to_string(),
            mode: ChangeMode::Delete,
            payload: None,
        };
        let (prepared, _) = snapshot
            .prepare(&[IndexedChange {
                index: 0,
                item: &delete,
            }])
            .unwrap();
        assert!(matches!(prepared[0], PreparedChange::Delete { .. }));
        let replace = content_item("file:asset.bin", ChangeMode::Replace, "text\n");
        let (prepared, _) = snapshot
            .prepare(&[IndexedChange {
                index: 0,
                item: &replace,
            }])
            .unwrap();
        assert_eq!(written(&prepared[0]), "text\n");
        let patch = patch_item("file:asset.bin", "a", "b");
        let error = match snapshot.prepare(&[IndexedChange {
            index: 0,
            item: &patch,
        }]) {
            Ok(_) => panic!("a text edit must not interpret binary bytes"),
            Err(error) => error.failure.error,
        };
        assert!(error.contains("not valid UTF-8"), "{error}");
        let hash = super::logical_snapshot::hash_target(&snapshot.files, "file:asset.bin").unwrap();
        assert_eq!(hash.hash, sha256_hex(&binary));
    }

    /// A planner-prepared item publishes its exact bytes, never its carrier's
    /// payload, and refuses when the in-flight view drifted from its `before`.
    #[test]
    fn prepared_item_effects_replace_carrier_interpretation() {
        use cairn_core::internal::resource_support::values::ResourceFileMutation;
        let mut snapshot = SnapshotFixture::default();
        snapshot.insert("lib/a.bin", [1_u8, 2]);
        let carrier = ChangeItem {
            target: "file:".to_string(),
            mode: ChangeMode::UnifiedPatch,
            payload: Some(serde_json::json!({
                "patch": "*** Begin Patch\n*** Delete File: lib/a.bin\n*** Add File: lib/b.bin\n+\n*** End Patch\n",
                "_resource_effects": true,
                "_resource_target": "cairn://p/test/skills/example",
                "_resource_mode": "patch",
            })),
        };
        snapshot.effects.insert(
            3,
            vec![
                ResourceFileMutation {
                    path: "lib/a.bin".to_string(),
                    before: Some(vec![1, 2]),
                    after: None,
                },
                ResourceFileMutation {
                    path: "lib/b.bin".to_string(),
                    before: None,
                    after: Some(vec![0xff, b'\r', b'\n']),
                },
            ],
        );
        let (prepared, summaries) = snapshot
            .prepare(&[IndexedChange {
                index: 3,
                item: &carrier,
            }])
            .unwrap();
        assert!(matches!(prepared[0], PreparedChange::Delete { .. }));
        match &prepared[1] {
            PreparedChange::Write {
                content, is_new, ..
            } => {
                assert_eq!(content, &[0xff, b'\r', b'\n']);
                assert!(is_new);
            }
            PreparedChange::Delete { .. } => panic!("expected write"),
        }
        assert_eq!(summaries, ["-file:lib/a.bin", "+file:lib/b.bin"]);
        for preview in [false, true] {
            let receipt = super::file_mutations::summarize_prepared_changes(
                &[IndexedChange {
                    index: 3,
                    item: &carrier,
                }],
                &prepared,
                &summaries,
                preview,
            );
            assert_eq!(receipt.len(), 1);
            assert_eq!(receipt[0].index, 3);
            assert_eq!(receipt[0].target, "cairn://p/test/skills/example");
            assert_eq!(receipt[0].mode, "patch");
            assert_eq!(receipt[0].kind, "resource");
            assert!(receipt[0].summary.contains("lib/a.bin"));
            assert!(receipt[0].summary.contains("lib/b.bin"));
        }

        snapshot.insert("lib/a.bin", [9_u8]);
        let error = match snapshot.prepare(&[IndexedChange {
            index: 3,
            item: &carrier,
        }]) {
            Ok(_) => panic!("drifted bytes must refuse the item"),
            Err(error) => error.failure,
        };
        assert_eq!(error.index, 3);
        assert!(error.error.contains("changed after this item was planned"));

        let without_effects = SnapshotFixture::default();
        let error = match without_effects.prepare(&[IndexedChange {
            index: 3,
            item: &carrier,
        }]) {
            Ok(_) => panic!("a marked carrier must never publish its placeholders"),
            Err(error) => error.failure.error,
        };
        assert!(error.contains("without its prepared effects"), "{error}");
    }

    #[test]
    fn blocking_report_keeps_body_opaque_and_spawn_metadata_structured() {
        let body = "{\"failures\":[{\"error\":\"task output, not a write failure\"}]}\nsecond line";
        let uri = "cairn://p/test/1/1/builder/call/one/artifact";
        let response = cairn_common::protocol::CallbackResponse {
            result: body.to_string(),
            artifact_uri: Some(uri.to_string()),
            ..Default::default()
        };
        let mut report = empty_change_report(Vec::new(), Vec::new(), None, false, false);
        report.blocking = Some(response.into());
        let encoded = serde_json::to_string(&report).unwrap();
        let wire: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(wire["blocking"]["text"], body);
        assert_eq!(wire["blocking"]["artifact_uri"], uri);
        assert!(wire.get("failures").is_none());
        let decoded: types::ChangeReport = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.blocking.unwrap().text, body);
        let replayed: serde_json::Value =
            serde_json::from_str(&replay::mark_as_replay(&encoded)).unwrap();
        assert_eq!(replayed["blocking"], wire["blocking"]);
    }

    fn patch_item(target: &str, old: &str, new: &str) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode: ChangeMode::Patch,
            payload: Some(serde_json::json!({
                "old_string": old,
                "new_string": new,
            })),
        }
    }

    #[test]
    fn prepare_file_changes_applies_wildcard_span_specimen() {
        // End-to-end through the change patch dispatch: the motivating specimen
        // (head ends in `{`, tail starts with a non-closer) resolves as a span
        // delete-and-replace, where the old global-balance net produced an
        // unsatisfiable brace constraint.
        let mut snapshot = SnapshotFixture::default();
        let file = "specimen.rs";
        let original = "fn lookup_project_by_cwd() {\n    old_impl();\n}\n\npub async fn handle_read_resource() {\n    body();\n}\n";
        snapshot.insert(file, original);
        let item = patch_item(
            "file:specimen.rs",
            "fn lookup_project_by_cwd() {~~*~~pub async fn handle_read_resource(",
            "fn lookup_project_by_cwd() {\n    new_impl();\n}\n\npub async fn handle_read_resource(",
        );
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write { content, .. } => {
                assert_eq!(
                    std::str::from_utf8(content).unwrap(),
                    "fn lookup_project_by_cwd() {\n    new_impl();\n}\n\npub async fn handle_read_resource() {\n    body();\n}\n"
                );
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_applies_wildcard_balanced() {
        let mut snapshot = SnapshotFixture::default();
        let file = "balanced.rs";
        snapshot.insert(file, "fn main() {\n    if x {\n        y;\n    }\n}\n");
        let item = patch_item(
            "file:balanced.rs",
            "fn main() {~~*~~}",
            "fn main() {\n    z;\n}",
        );
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write { content, .. } => {
                assert_eq!(
                    std::str::from_utf8(content).unwrap(),
                    "fn main() {\n    z;\n}\n"
                );
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_treats_escaped_marker_as_literal() {
        // A single escaped marker is not a wildcard edit — it is a literal
        // find/replace of the text `~~*~~`.
        let mut snapshot = SnapshotFixture::default();
        let file = "escaped.txt";
        snapshot.insert(file, "keep ~~*~~ here\n");
        let item = patch_item("file:escaped.txt", "\\~~*~~", "REPLACED");
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write { content, .. } => {
                assert_eq!(
                    std::str::from_utf8(content).unwrap(),
                    "keep REPLACED here\n"
                );
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn hash_file_target_captures_existing_and_missing() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("existing.txt"), "contents").unwrap();
        let existing = patch_item(
            &format!("file:{}", temp.path().join("existing.txt").display()),
            "contents",
            "changed",
        );
        let missing = ChangeItem {
            target: format!("file:{}", temp.path().join("missing.txt").display()),
            mode: ChangeMode::Create,
            payload: Some(serde_json::json!({ "content": "new" })),
        };

        let existing_hash = hash_file_target(temp.path(), &existing).unwrap();
        let missing_hash = hash_file_target(temp.path(), &missing).unwrap();

        assert!(existing_hash.exists);
        assert_eq!(existing_hash.hash, sha256_hex(b"contents"));
        assert!(!missing_hash.exists);
    }

    fn create_item(target: &str, payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode: ChangeMode::Create,
            payload: Some(payload),
        }
    }

    fn content_item(target: &str, mode: ChangeMode, content: &str) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode,
            payload: Some(serde_json::json!({ "content": content })),
        }
    }

    /// Every index of a write that is refused or stops early is in its report,
    /// as applied or as a failure.
    #[test]
    fn a_refused_or_stopped_write_reports_every_item() {
        let changes = vec![
            create_item("cairn://mcp", serde_json::json!({ "name": "a" })),
            create_item("cairn://mcp", serde_json::json!({ "name": "b" })),
            content_item("file:c.txt", ChangeMode::Create, "c"),
        ];
        let parse = |json: &str| serde_json::from_str::<types::ChangeReport>(json).unwrap();
        let indices = |report: &types::ChangeReport| {
            let mut indices: Vec<usize> = report
                .applied
                .iter()
                .map(|change| change.index)
                .chain(report.failures.iter().map(|failure| failure.index))
                .collect();
            indices.sort_unstable();
            indices
        };

        let denied = parse(&deny_change(&changes, 1, "Denied: no".to_string()));
        assert_eq!(indices(&denied), [0, 1, 2]);
        assert!(denied.applied.is_empty());
        assert_eq!(denied.failures[1].error, "Denied: no");
        assert!(denied.failures[0].error.starts_with("Not applied: item 1"));
        assert!(denied.failures[2].error.starts_with("Not applied: item 1"));

        let applied = vec![AppliedChange {
            index: 0,
            target: changes[0].target.clone(),
            mode: "create".to_string(),
            kind: "resource".to_string(),
            summary: "created".to_string(),
            data: None,
        }];
        let IndexedFailure { failure, .. } = *build_failure(1, &changes[1], "boom");
        let stopped = parse(&atomic_stop_report(&changes, applied, failure, None));
        assert_eq!(indices(&stopped), [0, 1, 2]);
        assert_eq!(stopped.failures[0].error, "boom");
        assert!(stopped.failures[1]
            .error
            .starts_with("Not attempted: item 1"));

        let request = McpCallbackRequest {
            payload: serde_json::json!({ "changes": [
                { "target": "cairn:~/todos", "mode": "append", "payload": {} },
                { "target": "cairn:~/todos", "mode": "bogus" },
            ] }),
            ..McpCallbackRequest::default()
        };
        let errors = cairn_common::change_validation::validate_change_value(&request.payload);
        assert!(!errors.is_empty());
        let invalid = parse(&validation_failure_report(&request, &errors));
        assert_eq!(indices(&invalid), [0, 1]);
    }

    #[test]
    fn prepare_file_changes_create_via_payload() {
        let snapshot = SnapshotFixture::default();
        let item = create_item(
            "file:created.txt",
            serde_json::json!({ "content": "hello\nworld\n" }),
        );
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write {
                content, is_new, ..
            } => {
                assert_eq!(std::str::from_utf8(content).unwrap(), "hello\nworld\n");
                assert!(is_new);
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_replace_via_payload() {
        let mut snapshot = SnapshotFixture::default();
        let file = "replace.txt";
        snapshot.insert(file, "old\n");
        let item = content_item("file:replace.txt", ChangeMode::Replace, "new\n");
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write {
                content, is_new, ..
            } => {
                assert_eq!(std::str::from_utf8(content).unwrap(), "new\n");
                assert!(!is_new);
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_append_existing_via_payload() {
        let mut snapshot = SnapshotFixture::default();
        let file = "append.txt";
        snapshot.insert(file, "first\n");
        let item = content_item("file:append.txt", ChangeMode::Append, "second\n");
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write {
                content, is_new, ..
            } => {
                assert_eq!(std::str::from_utf8(content).unwrap(), "first\nsecond\n");
                assert!(!is_new);
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_append_creates_missing_file() {
        let snapshot = SnapshotFixture::default();
        let item = content_item("file:new-append.txt", ChangeMode::Append, "created\n");
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write {
                content, is_new, ..
            } => {
                assert_eq!(std::str::from_utf8(content).unwrap(), "created\n");
                assert!(is_new);
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_append_uses_in_flight_content() {
        let snapshot = SnapshotFixture::default();
        let create = content_item("file:chain.txt", ChangeMode::Create, "one\n");
        let append = content_item("file:chain.txt", ChangeMode::Append, "two\n");
        let changes = vec![
            IndexedChange {
                index: 0,
                item: &create,
            },
            IndexedChange {
                index: 1,
                item: &append,
            },
        ];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[1] {
            PreparedChange::Write {
                content, is_new, ..
            } => {
                assert_eq!(std::str::from_utf8(content).unwrap(), "one\ntwo\n");
                assert!(!is_new);
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_patch_via_diff_payload() {
        let mut snapshot = SnapshotFixture::default();
        let file = "api.txt";
        snapshot.insert(file, "line one\nline two\nline three\n");
        let item = ChangeItem {
            target: "file:api.txt".to_string(),
            mode: ChangeMode::Patch,
            payload: Some(serde_json::json!({
                "diff": "--- a/api.txt\n+++ b/api.txt\n@@ -1,3 +1,3 @@\n line one\n-line two\n+line 2\n line three\n"
            })),
        };
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write { content, .. } => {
                assert_eq!(
                    std::str::from_utf8(content).unwrap(),
                    "line one\nline 2\nline three\n"
                );
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_patch_replace_all_via_payload() {
        let mut snapshot = SnapshotFixture::default();
        let file = "dup.txt";
        snapshot.insert(file, "x\nx\nx\n");
        let item = ChangeItem {
            target: "file:dup.txt".to_string(),
            mode: ChangeMode::Patch,
            payload: Some(serde_json::json!({
                "old_string": "x",
                "new_string": "y",
                "replace_all": true,
            })),
        };
        let changes = vec![IndexedChange {
            index: 0,
            item: &item,
        }];

        let (prepared, _) = snapshot.prepare(&changes).unwrap();
        match &prepared[0] {
            PreparedChange::Write { content, .. } => {
                assert_eq!(std::str::from_utf8(content).unwrap(), "y\ny\ny\n");
            }
            _ => panic!("expected write"),
        }
    }

    #[test]
    fn prepare_file_changes_patch_non_unique_after_earlier_item_errors() {
        // Bug #81: a later item's old_string is unique in the snapshot but becomes
        // non-unique against the in-flight content an earlier item produced.
        // The count runs against the working content the patch operates on, so
        // item B errors with a clear count message instead of failing-and-
        // reverting the whole batch with an empty error.
        let mut snapshot = SnapshotFixture::default();
        let file = "batch.txt";
        snapshot.insert(file, "alpha\nbeta\ngamma\n");
        // Item A makes a second "beta" appear in the in-flight content.
        let item_a = patch_item("file:batch.txt", "gamma", "beta");
        // Item B's old_string is unique in the snapshot but non-unique after A.
        let item_b = patch_item("file:batch.txt", "beta", "delta");
        let changes = vec![
            IndexedChange {
                index: 0,
                item: &item_a,
            },
            IndexedChange {
                index: 1,
                item: &item_b,
            },
        ];

        let err = match snapshot.prepare(&changes) {
            Ok(_) => panic!("expected failure for non-unique in-flight old_string"),
            Err(err) => err,
        };
        assert_eq!(err.failure.index, 1, "item B should be the failing item");
    }

    #[test]
    fn change_tool_name_accepts_mcp_names() {
        assert!(!is_change_tool_name("exchange"));
        assert!(!is_change_tool_name("mcp__cairn__write_extra"));
    }

    fn assistant_preview_event(sequence: i32, id: &str, name: &str) -> (i32, String) {
        (
            sequence,
            serde_json::json!({
                "toolUses": [{
                    "id": id,
                    "name": name,
                    "input": {"preview": true, "changes": []}
                }]
            })
            .to_string(),
        )
    }

    #[test]
    fn preview_lookup_uses_its_own_id_not_event_recency() {
        let rows = vec![
            assistant_preview_event(12, "other", "mcp__cairn__write"),
            assistant_preview_event(11, "current", "mcp__cairn__write"),
        ];
        let found = find_change_preview_in_assistant_rows("run", rows, "current").unwrap();
        assert_eq!(found.tool_use_id, "current");
        assert_eq!(found.sequence, 11);
        let rows = vec![assistant_preview_event(10, "old", "mcp__cairn__write")];
        assert!(find_change_preview_in_assistant_rows("run", rows, "current").is_none());
        let rows = vec![(
            11,
            serde_json::json!({"toolUses": [
                {"id":"one", "name":"write", "input":{"preview":true}},
                {"id":"two", "name":"write", "input":{"preview":true}}
            ]})
            .to_string(),
        )];
        let found = find_change_preview_in_assistant_rows("run", rows, "one").unwrap();
        assert_eq!(found.tool_use_id, "one");
    }

    fn assistant_rename_event(sequence: i32, id: &str, name: &str) -> (i32, String) {
        // A bare rename call: no `preview` field in the input, mode "rename".
        (
            sequence,
            serde_json::json!({
                "toolUses": [{
                    "id": id,
                    "name": name,
                    "input": {"changes": [{
                        "target": "file:a.rs",
                        "mode": "rename",
                        "payload": {"new_name": "X", "old_name": "Y"}
                    }]}
                }]
            })
            .to_string(),
        )
    }

    #[test]
    fn rename_call_without_explicit_preview_is_preview_shaped() {
        // Mirrors the runtime bug: a rename defaults to the preview path without
        // the agent passing preview:true, so the transcript matcher must still
        // recognize it as a preview event to mark pending and enable apply.
        let rows = vec![assistant_rename_event(11, "rename-1", "mcp__cairn__write")];
        let found = find_change_preview_in_assistant_rows("run", rows, "rename-1").unwrap();
        assert_eq!(found.tool_use_id, "rename-1");
    }

    #[test]
    fn input_is_preview_shaped_classifies_inputs() {
        use super::preview::input_is_preview_shaped;
        use serde_json::json;
        // An explicit `preview` boolean wins in either direction.
        assert!(!input_is_preview_shaped(
            &json!({"preview": false, "changes": [{"mode": "rename"}]})
        ));
        // Absent `preview`: only a rename item makes the call preview-shaped.
        assert!(!input_is_preview_shaped(
            &json!({"changes": [{"mode": "patch"}]})
        ));
    }

    #[test]
    fn applied_change_data_serializes_for_frontend_parser() {
        // Pins the wire shape the todos transcript renderer parses out of a
        // change result: applied[i].data is the post-mutation collection with
        // camelCase TodoItem fields. If this shape drifts, the UI parser breaks
        // silently, so this test is the contract.
        let change = AppliedChange {
            index: 0,
            target: "cairn:~/todos".to_string(),
            mode: "patch".to_string(),
            kind: "resource".to_string(),
            summary: "Patched 1 todos".to_string(),
            data: Some(serde_json::json!([
                { "id": "1", "content": "X", "status": "completed" }
            ])),
        };
        let value = serde_json::to_value(&change).unwrap();
        assert_eq!(value["data"][0]["id"], "1");
        assert_eq!(value["data"][0]["content"], "X");
        assert_eq!(value["data"][0]["status"], "completed");
    }

    #[test]
    fn report_serializes_only_signal_carrying_fields() {
        let report = empty_change_report(
            Vec::new(),
            vec![ChangeFailure {
                index: 1,
                target: "file:src/lib.rs".to_string(),
                mode: "patch".to_string(),
                kind: "file".to_string(),
                error: "old_string not found".to_string(),
            }],
            Some(CommitReport {
                branch: None,
                status: "failed".to_string(),
                sha: None,
                pr_number: None,
                message: None,
            }),
            true,
            false,
        );
        let value = serde_json::to_value(&report).unwrap();
        let object = value.as_object().unwrap();
        assert!(object.contains_key("failures"));
        assert!(object.contains_key("commit"));
        assert_eq!(
            object.get("partial_success"),
            Some(&serde_json::json!(true))
        );
    }

    /// The write's two serialization shapes, pinned in source order. A locked
    /// write takes the lock before it resolves the head. An optimistic one
    /// takes it after preparing and, under it, re-reads the head and the
    /// replay ledger before the seal — the compare-and-set that makes
    /// preparing outside the lock safe (I3, I5).
    #[test]
    fn logical_write_lock_precedes_head_resolution_and_publication() {
        let source = include_str!("mod.rs")
            .split_once("async fn handle_write_attempt(")
            .unwrap()
            .1
            .split_once("\nfn settle_deferred_pr_sync(")
            .unwrap()
            .0;
        let reserve = source.find("reserve_write_branch(").unwrap();
        let lock = source.find("\"logical write transaction\"").unwrap();
        assert!(source.find("prepare_current_write(").unwrap() < reserve && reserve < lock);
        let resolve = source[lock..]
            .find("resolve_current_for_read")
            .map(|offset| lock + offset)
            .unwrap();
        let prepare = source[resolve..]
            .find("apply_file_changes(")
            .map(|offset| resolve + offset)
            .unwrap();
        let publish = source[prepare..]
            .find("finalize_file_commit")
            .map(|offset| prepare + offset)
            .unwrap();
        assert!(lock < resolve && resolve < prepare && prepare < publish);

        let late_lock = source[lock + 1..]
            .find("\"logical write transaction\"")
            .map(|offset| lock + 1 + offset)
            .expect("an optimistic write takes the lock to seal");
        let late_reserve = source[prepare..late_lock]
            .find("reserve_write_branch(")
            .expect("the optimistic seal reserves before taking its store guard");
        assert!(late_reserve > 0);
        let seal = source[late_lock..]
            .find("finalize_file_commit(")
            .map(|offset| late_lock + offset)
            .unwrap();
        let replay_recheck = source[late_lock..seal]
            .find("replay::recorded_report")
            .expect("the replay ledger is re-read under the sealing lock");
        let head_recheck = source[late_lock..seal]
            .find("cairn_vcs::resolve_coordinate")
            .expect("the head is re-read under the sealing lock");
        let base_recheck = source[late_lock..seal]
            .find("capture_publication_base")
            .expect("the base and its declaration are re-read under the sealing lock");
        let base_capture = source[resolve..prepare]
            .find("capture_publication_base")
            .expect("the publication base is captured before interpreting patches");
        assert!(replay_recheck > 0 && head_recheck > 0 && base_recheck > 0 && base_capture > 0);
        let finalizer = include_str!("file_mutations.rs");
        let finalizer = finalizer
            .split_once("pub(super) async fn finalize_file_commit(")
            .unwrap()
            .1;
        let publication = finalizer.find("publish_logical_head_exported").unwrap();
        assert!(finalizer.find("reservation.covers(").unwrap() < publication);
        assert!(finalizer.find("revalidate_for_publication").unwrap() < publication);
        assert!(finalizer.find("branch_write_permit").unwrap() < publication);
    }
}

/// Advance a read-only authoring view of exact repository bytes using the same
/// interpreter as file preview/publication. Host paths never participate in
/// this logical view.
pub fn advance_file_planning_bytes(
    cwd: &str,
    files: &mut std::collections::BTreeMap<String, Vec<u8>>,
    item: &cairn_core::internal::callback::types::ChangeItem,
) -> Result<(), String> {
    use file_mutations::{prepare_file_changes_with_snapshot, PreparedChange};
    let worktree = std::path::Path::new(cwd);
    let snapshot: logical_snapshot::LogicalSnapshot = files
        .iter()
        .map(|(path, content)| (format!("file:{path}"), Some(content.clone())))
        .collect();
    let prepared = if item.mode == ChangeMode::Rename {
        let (_, spec, new_name) = file_mutations::parse_rename_spec(worktree, item)?;
        let sources = logical_snapshot::rename_sources(&snapshot, worktree)?;
        let plan = cairn_core::symbols::rename::compute_plan_from_files(&sources, spec, &new_name)?;
        file_mutations::prepare_rename_changes(worktree, 0, &plan).0
    } else {
        let indexed = [IndexedChange { index: 0, item }];
        prepare_file_changes_with_snapshot(
            worktree,
            &indexed,
            false,
            snapshot,
            &file_mutations::ItemFileEffects::new(),
        )
        .map_err(|error| error.failure.error)?
        .0
    };
    for change in prepared {
        match change {
            PreparedChange::Write {
                repo_path,
                content,
                outside_worktree: false,
                ..
            } => {
                files.insert(repo_path, content);
            }
            PreparedChange::Delete {
                repo_path,
                outside_worktree: false,
                ..
            } => {
                files.remove(&repo_path);
            }
            _ => {}
        }
    }
    Ok(())
}

/// Read only configuration plus explicitly addressed file inputs for library
/// lowering. Unrelated repository blobs and gitignore visibility are irrelevant.
pub fn library_planning_files(
    resolution: &cairn_core::internal::runs::branch::BranchResolution,
    request: &McpCallbackRequest,
    changes: &[cairn_core::internal::callback::types::ChangeItem],
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut files = std::collections::BTreeMap::new();
    let service = cairn_core_base::git::object_read::ObjectReadService::new(
        resolution.object_repository_path.clone(),
        resolution.commit_id.clone(),
        cairn_config::project_source::PROJECT_DIR.into(),
    )?;
    files.extend(service.tracked_files().map_err(|error| error.to_string())?);
    let indexed = changes
        .iter()
        .enumerate()
        .filter(|(_, item)| item.target.starts_with("file:"))
        .map(|(index, item)| IndexedChange { index, item })
        .collect::<Vec<_>>();
    let paths = file_mutations::logical_paths_for_changes(
        std::path::Path::new(&request.cwd),
        &indexed,
        false,
    )?;
    for path in paths {
        if files.contains_key(&path) {
            continue;
        }
        if let Some(bytes) = cairn_core_base::git::file_at_commit(
            resolution.object_repository_path.clone(),
            resolution.commit_id.clone(),
            &path,
        )? {
            files.insert(path, bytes);
        }
    }
    Ok(files.into_iter().collect())
}

#[cfg(test)]
mod commit_posture_tests {
    use super::commits_to_branch;

    #[test]
    fn only_a_branch_commit_answers_to_the_direct_to_base_posture() {
        // A store-only Workspace batch names its store commit's message.
        assert!(!commits_to_branch(true, false, false, true));
        // Ordinary and in-tree library batches keep the existing check,
        // including a resource-only batch that passes a message.
        assert!(commits_to_branch(true, false, true, false));
        assert!(commits_to_branch(true, false, false, false));
        // A store plan beside checkout file edits still commits to the branch.
        assert!(commits_to_branch(true, false, true, true));
        assert!(!commits_to_branch(true, true, true, false));
        assert!(!commits_to_branch(false, false, true, false));
    }
}

#[cfg(test)]
mod replay_tests;
