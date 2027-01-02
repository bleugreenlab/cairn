mod client;
pub(crate) mod file_mutations;
mod home_targets;
mod logical_snapshot;
pub(crate) mod outcome;
mod preview;
mod scratch;
mod syntax;
use cairn_core::internal::callback::write_replay as replay;
use cairn_core::internal::callback::write_report as types;
mod workspace_store;

use self::file_mutations::{
    apply_logical_file_batch, apply_prepared_logical, finalize_file_commit,
    record_agent_file_changes, reverted_file_changes, CommitOutcome, FileBatchSuccess,
};
use self::preview::{handle_apply_change, preview_change};
use cairn_common::authorization::AuthorityRequest;
use cairn_common::pr_action::PrAction;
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
use cairn_core_base::resource_support::blocking::blocking_append_kind;
use cairn_core_base::resource_support::blocking::validate_blocking_group;
use cairn_core_base::storage::RowExt;
use cairn_platform::stack::{off_frame, off_frame_typed};

use cairn_common::call_shape::is_change_tool_name;

fn rebase_item_index(changes: &[cairn_common::contract::ChangeItem]) -> Option<usize> {
    changes
        .iter()
        .position(|item| target_is_rebase(&item.target))
}

fn is_upstream_sync_patch(item: &cairn_common::contract::ChangeItem) -> bool {
    item.mode == ChangeMode::Patch
        && matches!(
            cairn_uri::parse_uri(&item.target),
            Some(cairn_uri::CairnResource::NodeUpstreamSync { .. })
        )
}

fn pr_action_item_index(changes: &[cairn_common::contract::ChangeItem]) -> Option<usize> {
    changes.iter().position(|item| {
        let Some(action) = item
            .payload
            .as_ref()
            .and_then(|payload| payload.get("action"))
        else {
            return false;
        };
        item.mode == ChangeMode::Patch
            && cairn_uri::parse_uri(&item.target)
                .and_then(|parsed| cairn_uri::delegate_thread_descendant(parsed).ok())
                .is_some_and(|resource| match resource {
                    cairn_uri::CairnResource::NodeArtifact { .. } => true,
                    cairn_uri::CairnResource::Node { .. } => {
                        action.as_str().and_then(PrAction::parse).is_some()
                    }
                    _ => false,
                })
    })
}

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
        // WHY: a table patch or delete passes here because the thread-db dispatch arm
        // refuses one without where=.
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

fn deny_change(
    changes: &[cairn_common::contract::ChangeItem],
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

fn separate_client_revokes(requests: &[(usize, AuthorityRequest)]) -> Option<(usize, String)> {
    let revokes: Vec<_> = requests
        .iter()
        .filter(|(_, request)| request.is_client_revoke())
        .collect();
    let [_, (second, _), ..] = revokes.as_slice() else {
        return None;
    };
    let mut ids: Vec<&str> = revokes
        .iter()
        .filter_map(|(_, request)| request.facts.client_revoke.as_ref())
        .flatten()
        .map(|client| client.id.as_str())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    Some((
        *second,
        format!(
            "Not asked: these revokes need the operator's approval, and separate changes would \
             show him a card each. Send them as one change, which shows one card: \
             write({{changes:[{{target:\"cairn://models/clients\",mode:\"patch\",payload:{{revoke:{}}}}}]}})",
            serde_json::json!(ids)
        ),
    ))
}

fn atomic_stop_report(
    changes: &[cairn_common::contract::ChangeItem],
    applied: Vec<AppliedChange>,
    failure: ChangeFailure,
    commit: Option<CommitReport>,
) -> String {
    let stopped_at = failure.index;
    let mut applied = applied;
    let unsettled = withdraw_uncommitted(changes, &[], &mut applied, &failure);
    let mut failures = vec![failure];
    report_unreported_items(
        changes,
        &applied,
        &mut failures,
        &format!(
            "Not attempted: item {stopped_at} failed and this write is atomic, so it stopped there."
        ),
    );
    failures.retain(|failure| {
        failure.index == stopped_at || !unsettled.iter().any(|item| item.index == failure.index)
    });
    let partial_success = !applied.is_empty();
    let mut report = empty_change_report(applied, failures, commit, partial_success, true);
    report.unsettled = unsettled;
    serde_json::to_string(&report)
        .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"))
}

fn withdraw_uncommitted(
    changes: &[cairn_common::contract::ChangeItem],
    scratch_indices: &[usize],
    applied: &mut Vec<AppliedChange>,
    failure: &ChangeFailure,
) -> Vec<types::UnsettledChange> {
    use cairn_core::internal::callback::delivery::ItemState;
    // WHY: an absolute-path target is written to disk as it is interpreted, so it outlives a
    // commit that never lands.
    let on_branch = |index: usize, target: &str| {
        matches!(
            target_family(&changes[index].target),
            Ok(TargetFamily::File)
        ) && !scratch_indices.contains(&index)
            && !target
                .strip_prefix("file:")
                .is_some_and(|path| std::path::Path::new(path).is_absolute())
    };
    let mut withdrawn: std::collections::BTreeSet<usize> = (0..failure.index)
        .filter(|index| on_branch(*index, &changes[*index].target))
        .filter(|index| !applied.iter().any(|change| change.index == *index))
        .collect();
    applied.retain(|change| {
        let discarded = on_branch(change.index, &change.target);
        if discarded {
            withdrawn.insert(change.index);
        }
        !discarded
    });
    withdrawn.remove(&failure.index);

    if let Some(delivery) = cairn_core::internal::callback::delivery::current_delivery() {
        for &index in &withdrawn {
            delivery.note_item(index, ItemState::NotApplied);
        }
        delivery.note_item(failure.index, ItemState::Failed);
    }
    withdrawn
        .into_iter()
        .map(|index| {
            let item = &changes[index];
            let (target, mode) = types::resource_origin(item)
                .unwrap_or((item.target.as_str(), mode_name(item.mode)));
            types::UnsettledChange {
                index,
                target: target.to_string(),
                mode: mode.to_string(),
                state: ItemState::NotApplied,
                note: format!(
                    "not applied: item {} failed before this write's file changes were committed, so this edit was discarded",
                    failure.index
                ),
            }
        })
        .collect()
}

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

// WHY: erased because a preview's apply re-enters this function, and an unboxed
// future would make its Send proof recursive.
pub fn handle_write<'a>(
    orch: &'a Orchestrator,
    request: &'a McpCallbackRequest,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    handle_write_with_expected_hashes(orch, request, &[])
}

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
                // WHY: a fresh identity cell; the outer call's would hand this child a sibling
                // child's ledger identity.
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

const INLINE_CHILD_SUSPENDED: &str = "Not applied: this change needs an approval that was not answered while the JavaScript cell could wait, so the request was withdrawn and nothing in this batch was applied. Make the change with a top-level write call, which waits for the answer.";

fn suspended_answer(
    changes: &[cairn_common::contract::ChangeItem],
    index: usize,
    marker: &str,
) -> String {
    if cairn_core::internal::callback::delivery::serving_inline_child() {
        deny_change(changes, index, INLINE_CHILD_SUSPENDED.to_string())
    } else {
        marker.to_string()
    }
}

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
            replay::scope_write(
                replay::DELIVERY_INPUT.scope(
                    crate::dispatch::replay::take()
                        .map_or_else(|| request.payload.clone(), |replay| replay.sent),
                    off_frame(|| async {
                        let call = match replay::invoking_write_call(orch, request).await {
                            Ok(call) => call,
                            Err(unavailable) => {
                                return refused_raw_delivery(
                                    &request.payload,
                                    &unavailable.message(),
                                )
                            }
                        };
                        // WHY: bound to a name, not `_`, or its teardown would end before settlement.
                        let _registration = call.as_ref().map(|call| call.register_found(orch));
                        serve_write(orch, request, expected_hashes).await
                    }),
                ),
            ),
        )
        .await
    })
}

async fn serve_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    expected_hashes: &[types::TargetHash],
) -> String {
    let delivery_input = replay::DELIVERY_INPUT.with(Clone::clone);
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

struct NormalizedWrite {
    payload: serde_json::Value,
    adjustments: Vec<(usize, cairn_common::adjustment::Adjustment)>,
    refused: Vec<ChangeFailure>,
}

async fn normalize_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
) -> NormalizedWrite {
    let mut normalized = payload.clone();
    let mut adjustments = cairn_common::change_validation::normalize_change_value(&mut normalized);
    let mut refused = Vec::new();
    // WHY: typed items hold no misplaced key, so the round trip below would drop one that
    // validation has yet to refuse.
    let misplaced = !cairn_common::call_shape::misplaced_change_keys(&normalized).is_empty();
    if let Some(raw_items) = normalized.get("changes").filter(|_| !misplaced).cloned() {
        if let Ok(mut items) =
            serde_json::from_value::<Vec<cairn_common::contract::ChangeItem>>(raw_items)
        {
            let (mapped, failures) = orch
                .resources()
                .normalize_payloads(orch, request, &mut items)
                .await;
            let mut rewritten = !mapped.is_empty();
            adjustments.extend(mapped);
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

async fn canonical_thread_target(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &str,
) -> Option<(String, cairn_common::adjustment::Adjustment)> {
    let absolute = if target.starts_with("cairn://p/") {
        target.to_string()
    } else if target.starts_with("cairn:@") {
        cairn_core_base::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db, request, target,
        )
        .await
        .ok()?
    } else {
        return None;
    };
    cairn_core_base::threads::aliases::canonical_target(&orch.db, &absolute).await
}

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

pub(crate) fn attach_adjustments(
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

fn attach_held_notes(report: String, notes: Vec<String>) -> String {
    match serde_json::from_str::<self::types::ChangeReport>(&report) {
        Ok(mut parsed) => {
            parsed.held_publications = notes;
            serde_json::to_string(&parsed).unwrap_or(report)
        }
        Err(_) => format!("{}\n\n{report}", notes.join("\n")),
    }
}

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
        return compact_runless_report(&report);
    }
    let footer = match recorded_report_address(orch, request, &report).await {
        Ok(uri) => format!(
            "\n\n[change report cut to fit this client's tool-result limit — continue: {uri}]"
        ),
        Err(error) => {
            log::error!("a cut write report could not be recorded: {error}");
            format!(
                "\n\n[change report cut to fit this client's tool-result limit; recording the rest failed ({error}). This write is not applied again by reading or retrying this result.]"
            )
        }
    };
    cut_report(&report, room, &footer)
}

async fn recorded_report_address(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    report: &str,
) -> Result<String, String> {
    let db = &orch.db.local;
    let call = replay::invoking_write_call(orch, request)
        .await
        .map_err(|unavailable| {
            format!("this write's call could not be identified: {unavailable}")
        })?;
    if let Some(call) = call {
        if let Ok(None) = replay::recorded_report_checked(db, &call).await {
            replay::record_report(db, &call, report).await;
        }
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

fn pop_last(map: &mut serde_json::Map<String, serde_json::Value>, key: &str) -> bool {
    map.get_mut(key)
        .and_then(serde_json::Value::as_array_mut)
        .and_then(Vec::pop)
        .is_some()
}

const RUNLESS_ERROR_BYTES: usize = 160;
const RUNLESS_URI_ID_BYTES: usize = 21;
const RUNLESS_RECEIPT_FRAME: usize = 512;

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

// WHY: `revert` and `apply` are absent: `revert` reports one entry and must be the
// sole change, and `apply` is refused before effects on a run-less call.
const RUNLESS_FANOUT_MODES: [&str; 2] = ["rename", "unified_patch"];

// WHY: a mode synonym is reported under its canonical name, which can be longer
// than the name written.
const RUNLESS_LONGEST_MODE: &str = "replace";

fn runless_receipt_bound(index: usize, target: &str, mode: &str) -> usize {
    let mode = if mode.len() < RUNLESS_LONGEST_MODE.len() {
        RUNLESS_LONGEST_MODE
    } else {
        mode
    };
    let uri = format!("{target}/{}", "9".repeat(RUNLESS_URI_ID_BYTES));
    let applied = serde_json::json!({"index": index, "target": target, "mode": mode, "uri": uri});
    // WHY: serde escapes a quote to two bytes, the worst case per kept byte.
    let error = "\"".repeat(RUNLESS_ERROR_BYTES);
    let failed =
        serde_json::json!({"index": index, "target": target, "mode": mode, "error": error});
    let line = format!("[{index}] {target} {mode}: {error}; ").len();
    (applied.to_string().len() + 1).max(failed.to_string().len() + 1 + line)
}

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
            match map.get_mut("commit").and_then(Value::as_object_mut) {
                Some(commit) if commit.contains_key("message") => {
                    commit.remove("message");
                    commit.remove("pr_number");
                }
                _ => break,
            }
        }
    }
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

    pub fn after_replay_lookup(tool_use_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PAUSES
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), pause.clone());
        pause
    }

    pub fn before_seal(tool_use_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        SEAL_PAUSES
            .lock()
            .unwrap()
            .insert(tool_use_id.to_string(), pause.clone());
        pause
    }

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteLocking {
    Optimistic,
    Locked,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplayEpoch {
    Locked,
    Unchecked,
    Checked,
}

async fn handle_write_under_barrier(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    drained: &mut Vec<cairn_core::internal::runs::batches::held::Drained>,
    expected_hashes: &[types::TargetHash],
    refused: &[ChangeFailure],
) -> String {
    let mut epoch = ReplayEpoch::Locked;
    // WHY: off this frame, because the attempt carries every preparation and sealing
    // state of the write and would deepen this poll stack.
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
    let replayed = match guard {
        Ok(_) => !matches!(
            replay::recorded_report_checked(&orch.db.local, &call).await,
            Ok(None)
        ),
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
            return Ok(None);
        }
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

fn commits_to_branch(
    has_message: bool,
    preview: bool,
    has_file_targets: bool,
    store_bound: bool,
) -> bool {
    has_message && !preview && (has_file_targets || !store_bound)
}

async fn read_only_write_refusal(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &ChangePayload,
) -> Option<String> {
    let run_id = request.run_id.as_deref()?;
    if payload.preview.unwrap_or_else(|| {
        payload
            .changes
            .iter()
            .any(|item| item.mode == ChangeMode::Rename)
    }) {
        return None;
    }
    let file_effect = |item: &cairn_common::contract::ChangeItem| {
        matches!(target_family(&item.target), Ok(TargetFamily::File))
            || matches!(item.mode, ChangeMode::Revert | ChangeMode::UnifiedPatch)
            || is_upstream_sync_patch(item)
            || (item.mode == ChangeMode::Patch
                && target_is_rebase(&item.target)
                && matches!(
                    item.payload
                        .as_ref()
                        .and_then(|payload| payload["action"].as_str())
                        .map(str::trim),
                    Some(
                        "replay"
                            | "fast-forward-from-origin"
                            | "merge-origin"
                            | "repair"
                            | "regenerate"
                            | "rebuild"
                    )
                ))
            || orch.resources().changes_definition_files(item)
    };
    let first = payload.changes.iter().position(file_effect)?;
    match cairn_core::execution::jobs::run_is_read_only(orch, run_id).await {
        Ok(false) => None,
        Err(error) => Some(deny_change(
            &payload.changes,
            first,
            format!("Cannot verify the agent's authority to write files: {error}"),
        )),
        Ok(true) => {
            let scratch = match scratch::Plan::resolve(orch, request, &payload.changes).await {
                Ok(scratch) => scratch,
                Err((index, message)) => {
                    return Some(deny_change(&payload.changes, index, message))
                }
            };
            payload
                .changes
                .iter()
                .enumerate()
                .find(|(index, item)| !scratch.items.contains_key(index) && file_effect(item))
                .map(|(index, _)| {
                    deny_change(
                        &payload.changes,
                        index,
                        "This agent is read-only and cannot write files.".into(),
                    )
                })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_write_attempt(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    drained: &mut Vec<cairn_core::internal::runs::batches::held::Drained>,
    locking: WriteLocking,
    epoch: &mut ReplayEpoch,
    preparation_attempt: u32,
    expected_hashes: &[types::TargetHash],
    refused: &[ChangeFailure],
) -> String {
    let validation_errors =
        cairn_common::change_validation::validate_change_value(&request.payload);
    if !validation_errors.is_empty() {
        return validation_failure_report(request, &validation_errors);
    }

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

    let home_targets = home_targets::resolve(orch, request, &mut payload.changes).await;
    if let Some(refusal) = read_only_write_refusal(orch, request, &payload).await {
        return refusal;
    }
    if cairn_core::internal::callback::delivery::serving_inline_child() {
        if let Some((index, message)) = inline_child_refusal(orch, &payload).await {
            return deny_change(&payload.changes, index, message);
        }
    }

    // WHY: refused items are never planned: planning one would refuse its valid
    // siblings and publish its bytes beside the Workspace store group.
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
    let library_plan_commit = library_plan
        .as_ref()
        .filter(|plan| plan.workspace.is_none())
        .map(|plan| plan.commit_id.clone());
    let mut file_effects = file_mutations::ItemFileEffects::new();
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
    if has_file_targets {
        if let Some(index) = payload.changes.iter().position(is_upstream_sync_patch) {
            return deny_change(
                &payload.changes,
                index,
                "Refusing cairn:~/upstream-sync in a batch with file edits. Nothing in this batch was applied. Send the upstream-sync patch as a separate write.".into(),
            );
        }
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
                "Refusing a pull-request action in a batch with file edits: it pushes or merges through the project's version-control store, whose lock this batch's file commit holds until it seals. Nothing in this batch was applied. Send the file edits with their commit_msg as one write, then the action as its own write: write({changes:[{target:\"cairn:~/create-pr\",mode:\"patch\",payload:{action:\"publish\"}}]}).".to_string(),
            );
        }
    }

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

    // WHY: a preview reads and hashes its targets, so it meets the refusals a write would even
    // though it returns before the batch is prepared. It cannot ask for a denied read, so it
    // refuses one.
    let previews = payload.preview.unwrap_or(false)
        || payload
            .changes
            .iter()
            .any(|item| item.mode == ChangeMode::Rename);
    let deny_read = orch.sandbox_deny_read();
    let residence = std::path::Path::new(&request.cwd);
    if let Some((index, refusal)) = payload
        .changes
        .iter()
        .enumerate()
        .filter(|(index, _)| !scratch.items.contains_key(index))
        .find_map(|(index, item)| {
            use cairn_core::internal::authorization::protected;
            protected::structured_change_refusal(&orch.config_dir, residence, item)
                .or_else(|| {
                    previews
                        .then(|| protected::preview_read_refusal(&deny_read, residence, item))
                        .flatten()
                })
                .map(|refusal| (index, refusal))
        })
    {
        return deny_change(&payload.changes, index, refusal);
    }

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

        let prepared = cairn_core::internal::authorization::prepare::prepare_batch(
            orch,
            request,
            &payload.changes,
            &scratch_indices,
        )
        .await;
        for (index, outcome) in &prepared {
            match outcome {
                cairn_core::internal::authorization::prepare::Prepared::Refused(message) => {
                    return deny_change(&payload.changes, *index, message.clone());
                }
                cairn_core::internal::authorization::prepare::Prepared::Invalid(error) => {
                    return deny_change(&payload.changes, *index, format!("Refused: {error}"));
                }
                cairn_core::internal::authorization::prepare::Prepared::Authority(_) => {}
            }
        }

        let allow_escape = {
            use cairn_core::internal::authorization::fence;
            use cairn_core::models::Fence;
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
                        let in_sandbox =
                            cairn_core_base::services::sandbox::in_sandbox_write_roots(residence);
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
                                continue;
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
                            if !full.is_absolute() {
                                continue;
                            }
                            if cairn_common::paths::path_within_any(&full, &in_sandbox) {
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

        let authority_requests: Vec<(usize, AuthorityRequest)> = prepared
            .into_iter()
            .filter_map(|(index, outcome)| match outcome {
                cairn_core::internal::authorization::prepare::Prepared::Authority(request) => {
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
            if let Some((index, message)) = separate_client_revokes(&authority_requests) {
                return deny(index, message);
            }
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
            let Some(actor) =
                cairn_core::internal::authorization::resolve_actor(orch, request).await
            else {
                let (index, first) = &authority_requests[0];
                let message = match first {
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

        let write_call = match replay::invoking_write_call(orch, request).await {
            Ok(call) => call,
            Err(unavailable) => return refused_delivery(&payload.changes, &unavailable.message()),
        };

        // WHY: a generated draft is a new revision that clears verification, so it applies
        // only under its own call's resource claim, never under a file batch's ledger.
        let draft_item = payload
            .changes
            .iter()
            .position(cairn_inference_host::inference_generate::scope::submits_draft);
        if let Some(index) = draft_item.filter(|_| has_file_targets || write_call.is_none()) {
            return deny_change(
                &payload.changes,
                index,
                cairn_inference_host::inference_generate::scope::UNGUARDED_DRAFT.to_string(),
            );
        }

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
                Ok(resolution) => {
                    use crate::benchmark_containment as policy;
                    if policy::configured() == policy::Mode::Project
                        && (!policy::branch_roots_allowed(
                            &orch.config_dir,
                            &request.cwd,
                            &resolution,
                        ) || prepared_write.as_ref().is_some_and(|prepared| {
                            prepared.coordinate.store != resolution.repository_path
                        }))
                    {
                        return deny_change(&payload.changes, 0, policy::REFUSAL.to_string());
                    }
                    Some(resolution)
                }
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

        for expected in expected_hashes.iter().filter(|hash| {
            matches!(
                hash.kind.as_str(),
                "file"
                    | "logical-tree"
                    | "resource-effects"
                    | cairn_core_base::resource_support::values::WORKSPACE_EFFECTS_KIND
            )
        }) {
            let actual = if expected.kind == "logical-tree" {
                Ok(logical_snapshot::hash_namespace(&logical_snapshot))
            } else if expected.kind
                == cairn_core_base::resource_support::values::WORKSPACE_EFFECTS_KIND
            {
                store_plan
                    .as_ref()
                    .map(|plan| plan.effects_hash().into())
                    .ok_or_else(|| "no Workspace configuration effects are planned".to_string())
            } else if expected.kind == "resource-effects" {
                Ok(
                    cairn_core_base::resource_support::values::resource_file_effects_hash(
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
        let has_resource_items = payload
            .changes
            .iter()
            .any(|item| matches!(target_family(&item.target), Ok(TargetFamily::Resource)));
        let mut resource_progress: Option<replay::ResourceWriteProgress> = None;
        if let Some(call) = write_call
            .as_ref()
            .filter(|_| !has_file_targets || has_resource_items || has_scratch)
        {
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
        let syntax_baselines = syntax::baselines(&payload.changes, &logical_snapshot);
        let mut applied: Vec<AppliedChange> = Vec::new();
        let mut failures: Vec<ChangeFailure> = Vec::new();
        let mut uncommitted: Vec<types::UnsettledChange> = Vec::new();
        let mut commit: Option<CommitReport> = None;
        let mut affected_paths: Vec<String> = Vec::new();
        let mut recorded_changes = Vec::new();
        let mut logical_mutations = Vec::new();
        let mut first_file_change: Option<IndexedChange<'_>> = None;
        let mut deferred_pr_syncs: Vec<(usize, String, String, cairn_pr::actions::DeferredPrSync)> =
            Vec::new();
        let mut store_publication = workspace_store::StorePublication::default();
        let mut deferred_gate: Option<usize> = None;
        let mut index = 0;

        while index < payload.changes.len() {
            let item = &payload.changes[index];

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
                if blocking_append_kind(item).is_some() {
                    index += 1;
                    continue;
                }
                if resume_gate_indices.contains(&index) {
                    deferred_gate = Some(index);
                    index += 1;
                    continue;
                }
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
                let store_item = store_plan
                    .as_ref()
                    .filter(|plan| plan.mutations.contains_key(&index));
                let admitted: Vec<usize> = match store_item {
                    Some(plan) => plan.mutations.keys().copied().collect(),
                    None => vec![index],
                };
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

        syntax::note_introduced_errors(&mut applied, &syntax_baselines, &logical_snapshot);
        cairn_core::internal::execution::placement::filing::finish().await;
        for change in &mut applied {
            change.summary =
                cairn_core::internal::execution::placement::filing::resolve(&change.summary);
        }
        let first_file_change_index = first_file_change.as_ref().map(|change| change.index);
        let had_file_change = first_file_change.is_some();
        let mut publication_requirement =
            cairn_core_base::merge_requests::queries::PublicationRequirement::DeferredUntilPublication;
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
            // WHY: an optimistic batch holds only file items, so refusing on an unreadable
            // ledger here leaves nothing applied.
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
                    if atomic {
                        return settle_claim(
                            &mut resource_progress,
                            atomic_stop_report(&payload.changes, applied, failure, failure_commit),
                        )
                        .await;
                    }
                    uncommitted = withdraw_uncommitted(
                        &payload.changes,
                        &scratch_indices,
                        &mut applied,
                        &failure,
                    );
                    uncommitted
                        .retain(|item| !failures.iter().any(|failure| failure.index == item.index));
                    if revert_commit.is_none() {
                        if let Some(failure_commit) = failure_commit {
                            commit = Some(failure_commit);
                        }
                    }
                    failures.push(failure);
                }
            }
            #[cfg(feature = "test-utils")]
            test_pause::published(request.tool_use_id.as_deref()).await;

            // WHY: the commit is noted before the ledger write, so a ledger failure cannot
            // erase an accepted commit from the answer.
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
        drop(write_store_guard);
        drop(write_reservation);
        // WHY: boxed so a resource-only write does not carry the completion future on its
        // poll stack.
        let completion = Box::pin(async {
            if commit
                .as_ref()
                .and_then(|report| report.sha.as_ref())
                .is_some()
            {
                let inputs: Vec<_> = recorded_changes
                    .iter()
                    .map(|change| cairn_core::routes::file_changes::FileChangeInput {
                        path: change.path.clone(),
                        previous_path: None,
                        status: change.status.to_string(),
                        additions: change.additions,
                        deletions: change.deletions,
                    })
                    .collect();
                if let Err(error) = record_agent_file_changes(orch, request, &inputs).await {
                    log::warn!("Failed to record file changes: {error}");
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
            let pushed_branch = matches!(
                publication_requirement,
                cairn_core_base::merge_requests::queries::PublicationRequirement::RequiredForOpenPr
            )
            .then(|| {
                logical_resolution
                    .as_ref()
                    .map(|resolution| resolution.rev.clone())
            })
            .flatten();
            let published = match (export, publication_requirement) {
            (Err(error), _) => Err(error),
            (Ok(()), cairn_core_base::merge_requests::queries::PublicationRequirement::RequiredForOpenPr) => {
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
                    None => Ok(None),
                }
            }
            (
                Ok(()),
                cairn_core_base::merge_requests::queries::PublicationRequirement::DeferredUntilPublication,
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
                for (index, ..) in &deferred_pr_syncs {
                    settle_deferred_pr_sync(
                        &mut applied, *index,
                        "pull request sync is pending: the branch push failed (see the publication failure). Resolve the push failure; the saved version remains owed",
                    );
                }
                commit = Some(CommitReport {
                    branch: commit.as_ref().and_then(|report| report.branch.clone()),
                    status: "sealed locally; unpublished".to_string(),
                    sha: sealed_sha,
                    pr_number: commit.as_ref().and_then(|report| report.pr_number),
                    message: Some(error),
                });
                let report = change_report_json(applied, failures, commit, atomic);
                if let (Some(call), replay::LedgerClaim::Claimed) =
                    (write_call.as_ref(), ordinary_ledger_claim)
                {
                    replay::finalize_report(&orch.db.local, call, &report).await;
                }
                return settle_claim(&mut resource_progress, report).await;
            }
            let pushed_head = published.ok().flatten();
            let pushed =
                pushed_branch
                    .as_deref()
                    .map(|branch| cairn_pr::actions::PublishedBranch {
                        branch,
                        head: pushed_head.as_deref(),
                    });
            for (index, _, _, deferral) in &deferred_pr_syncs {
                use cairn_pr::actions::DeferredPrSyncOutcome;
                match cairn_pr::actions::complete_deferred_pr_sync(orch, deferral, pushed).await {
                    Ok(DeferredPrSyncOutcome::Synced { submission }) => {
                        let line = submission.as_ref().and_then(
                            cairn_core_base::merge_requests::submission::SubmitOutcome::reply_line,
                        );
                        let summary = std::iter::once(
                            "pull request synced after this write released its store lock"
                                .to_string(),
                        )
                        .chain(line)
                        .collect::<Vec<_>>()
                        .join(". ");
                        settle_deferred_pr_sync(&mut applied, *index, &summary)
                    }
                    Ok(
                        DeferredPrSyncOutcome::Held { reply }
                        | DeferredPrSyncOutcome::Moot { reply },
                    ) => settle_deferred_pr_sync(&mut applied, *index, &reply),
                    Err(error) => {
                        settle_deferred_pr_sync(&mut applied, *index, &format!(
                            "pull request sync is blocked: {error}. The saved version remains owed. Fix the reported cause so settlement can sync it"
                        ));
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

            let sealed_sha = commit.as_ref().and_then(|report| report.sha.clone());
            let check_summary: Option<String> = if let (true, Some(sealed_sha)) =
                (had_file_change, sealed_sha.as_deref())
            {
                let run_context = cairn_core_base::run_context::lookup_run(&orch.db.local, request)
                    .await
                    .ok();
                let tool_use_id = write_call
                    .as_ref()
                    .map(|call| call.tool_use_id().to_string())
                    .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                if let Some(ctx) = run_context.as_ref() {
                    cairn_core::internal::execution::checks::cancel_stale_review_on_branch_advance(
                        orch,
                        &ctx.job_id,
                        cairn_core::internal::execution::checks::BranchAdvance::Commit,
                    )
                    .await;
                }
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
            report.unsettled = uncommitted;
            report.partial_success = !report.applied.is_empty() && !report.failures.is_empty();
            if report.commit.is_some() {
                report.advance_pending = prepared_write
                    .as_ref()
                    .and_then(|prepared| prepared.coordinate.advance_pending.clone());
            }
            if let Some(progress) = resource_progress.as_mut() {
                progress.disarm();
            }
            let mut blocking_checkpointed = false;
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
                blocking_request.tool_use_id = write_call
                    .as_ref()
                    .map(|call| call.tool_use_id().to_string());
                let checkpoint = if let Some(call) = write_call.as_ref() {
                    let outer = append_check_summary(
                        serde_json::to_string(&report).expect("write report serializes"),
                        &check_summary,
                    );
                    if resource_progress.is_some() {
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
                                    cairn_core_base::resource_support::blocking::BlockingResult {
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
    #[test]
    fn a_gate_shares_its_call_only_with_items_that_do_not_wait() {
        assert_eq!(super::resume_gate_group_refusal(0, true), None);
        assert_eq!(super::resume_gate_group_refusal(1, false), None);
        assert!(super::resume_gate_group_refusal(1, true).is_some());
        assert!(super::resume_gate_group_refusal(2, false).is_some());
    }
}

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

fn file_commit_indices(
    changes: &[cairn_common::contract::ChangeItem],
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

// WHY: every return past a claim passes here; a claimed row left to its carrier's
// drop is sealed as stopped.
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

fn settle_deferred_pr_sync(applied: &mut [AppliedChange], index: usize, outcome: &str) {
    if let Some(change) = applied.iter_mut().find(|change| change.index == index) {
        change.summary = change
            .summary
            .replace(cairn_pr::actions::DEFERRED_PR_SYNC_PENDING, outcome);
    }
}

#[cfg(test)]
mod pr_action_item_tests {
    use super::{pr_action_item_index, PrAction};
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::ChangeMode;
    use serde_json::json;

    fn item(target: &str, mode: ChangeMode, payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode,
            payload: Some(payload),
        }
    }

    #[test]
    fn only_a_patch_carrying_a_pull_request_action_is_one() {
        let artifact = "cairn://p/chg/1/1/builder/create-pr";
        let node = "cairn://p/chg/1/1/pr";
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
            item(node, ChangeMode::Patch, json!({"action": "stop"})),
            item(node, ChangeMode::Patch, json!({"action": "retry"})),
            item(artifact, ChangeMode::Patch, json!({"action": "publish"})),
        ];
        assert_eq!(pr_action_item_index(&changes), Some(6));
        assert_eq!(pr_action_item_index(&changes[..6]), None);
        for action in PrAction::ALL {
            let change = item(node, ChangeMode::Patch, json!({"action": action.as_str()}));
            assert_eq!(pr_action_item_index(&[change]), Some(0), "{action:?}");
        }
    }
}

#[cfg(test)]
mod change_preview_tests {
    use super::file_mutations::{
        hash_file_target, prepare_file_changes_with_snapshot, sha256_hex, PreparedChange,
    };
    use super::preview::find_change_preview_in_assistant_rows;
    use super::*;
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::ChangeMode;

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

    #[test]
    fn prepared_item_effects_replace_carrier_interpretation() {
        use cairn_core_base::resource_support::values::ResourceFileMutation;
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
    fn prepare_file_changes_refuses_a_repeated_wildcard_head() {
        for replace_all in [false, true] {
            let mut snapshot = SnapshotFixture::default();
            snapshot.insert(
                "repeated.rs",
                "fn a() {\n    one();\n}\n\nfn a() {\n    two();\n}\n",
            );
            let mut item = patch_item("file:repeated.rs", "fn a() {~~*~~}", "fn a() {}");
            item.payload.as_mut().unwrap()["replace_all"] = serde_json::json!(replace_all);
            let changes = vec![IndexedChange {
                index: 0,
                item: &item,
            }];
            let error = match snapshot.prepare(&changes) {
                Ok(_) => panic!("a repeated head must be refused"),
                Err(error) => error.failure.error,
            };
            assert!(error.contains("repeated.rs:1:1-8"), "{error}");
            assert!(error.contains("repeated.rs:5:1-8"), "{error}");
        }
    }

    #[test]
    fn prepare_file_changes_balances_wildcards_by_file_language() {
        let cases = [
            (
                "lifetimes.rs",
                "impl S {~~*~~}",
                "impl S {\n    fn g<'a>(x: &'a str, y: &'a str) {\n        x;\n    }\n    fn h() {}\n}\nfn after() {}\n",
                "impl S {}",
                "impl S {}\nfn after() {}\n",
            ),
            (
                "template.ts",
                "function f() {~~*~~}",
                "function f() {\n  const s = `}${g({ a: `}` })}}`;\n  return s;\n}\nafter();\n",
                "function f() {}",
                "function f() {}\nafter();\n",
            ),
            (
                "comment.py",
                "d = {~~*~~}",
                "d = {\n    # closes } here, don't stop\n    'a': 1,\n}\nafter = 1\n",
                "d = {}",
                "d = {}\nafter = 1\n",
            ),
        ];
        for (file, old, original, new, expected) in cases {
            let mut snapshot = SnapshotFixture::default();
            snapshot.insert(file, original);
            let item = patch_item(&format!("file:{file}"), old, new);
            let changes = vec![IndexedChange {
                index: 0,
                item: &item,
            }];
            let (prepared, _) = snapshot.prepare(&changes).unwrap();
            match &prepared[0] {
                PreparedChange::Write { content, .. } => {
                    assert_eq!(std::str::from_utf8(content).unwrap(), expected, "{file}");
                }
                _ => panic!("expected write"),
            }
        }
    }

    #[test]
    fn prepare_file_changes_treats_escaped_marker_as_literal() {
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
    fn a_failed_write_withdraws_branch_edits_and_keeps_what_reached_disk() {
        let changes = vec![
            content_item("file:/abs/kept.txt", ChangeMode::Create, "kept"),
            content_item("file:dropped.txt", ChangeMode::Create, "dropped"),
            content_item("file:scratch.txt", ChangeMode::Create, "scratch"),
            create_item("cairn://mcp", serde_json::json!({ "name": "a" })),
        ];
        let mut applied: Vec<AppliedChange> = changes[..3]
            .iter()
            .enumerate()
            .map(|(index, item)| AppliedChange {
                index,
                target: item.target.clone(),
                mode: "create".to_string(),
                kind: "file".to_string(),
                summary: String::new(),
                data: None,
            })
            .collect();
        let IndexedFailure { failure, .. } = *build_failure(3, &changes[3], "boom");

        let withdrawn = withdraw_uncommitted(&changes, &[2], &mut applied, &failure);
        let kept: Vec<usize> = applied.iter().map(|change| change.index).collect();
        assert_eq!(kept, [0, 2]);
        assert_eq!(withdrawn.len(), 1);
        assert_eq!(withdrawn[0].index, 1);
        assert_eq!(withdrawn[0].target, "file:dropped.txt");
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
        let mut snapshot = SnapshotFixture::default();
        let file = "batch.txt";
        snapshot.insert(file, "alpha\nbeta\ngamma\n");
        let item_a = patch_item("file:batch.txt", "gamma", "beta");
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
        let rows = vec![assistant_rename_event(11, "rename-1", "mcp__cairn__write")];
        let found = find_change_preview_in_assistant_rows("run", rows, "rename-1").unwrap();
        assert_eq!(found.tool_use_id, "rename-1");
    }

    #[test]
    fn input_is_preview_shaped_classifies_inputs() {
        use super::preview::input_is_preview_shaped;
        use serde_json::json;
        assert!(!input_is_preview_shaped(
            &json!({"preview": false, "changes": [{"mode": "rename"}]})
        ));
        assert!(!input_is_preview_shaped(
            &json!({"changes": [{"mode": "patch"}]})
        ));
        for shaped in [
            json!({"changes": "[{\"mode\": \"rename\"}]"}),
            json!({"changes": [{"mode": "patch", "preview": true}]}),
        ] {
            assert!(input_is_preview_shaped(&shaped), "{shaped}");
        }
    }

    #[test]
    fn applied_change_data_serializes_for_frontend_parser() {
        // WHY: the todos transcript renderer parses `applied[].data` by these camelCase
        // field names.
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

pub fn advance_file_planning_bytes(
    cwd: &str,
    files: &mut std::collections::BTreeMap<String, Vec<u8>>,
    item: &cairn_common::contract::ChangeItem,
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

pub fn library_planning_files(
    resolution: &cairn_core::internal::runs::branch::BranchResolution,
    request: &McpCallbackRequest,
    changes: &[cairn_common::contract::ChangeItem],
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
        assert!(!commits_to_branch(true, false, false, true));
        assert!(commits_to_branch(true, false, true, false));
        assert!(commits_to_branch(true, false, false, false));
        assert!(commits_to_branch(true, false, true, true));
        assert!(!commits_to_branch(true, true, true, false));
        assert!(!commits_to_branch(false, false, true, false));
    }
}

#[cfg(test)]
mod replay_tests;
