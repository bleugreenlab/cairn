use super::classes::{drop_classes_that_do_not_raise, run_reply_with_adjustments};
use super::durable::{NO_RESUMABLE_CALL, SCRIPT_CANNOT_PARK};
use super::host_batch::BACKGROUND_REQUESTED;
use super::normalized::handle_normalized_run;
use cairn_core::internal::callback::types::{parse_payload, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{
    NestedAnswer, FILED_WITHOUT_WAIT, INLINE_CHILD_DETACHED, NESTED_IN_WRITE,
};
use cairn_core::internal::runs::batches::output::{run_envelope, run_input_refusal};
use cairn_core::internal::runs::batches::settlement::{
    RUN_BATCH_SUSPENDED_MARKER, RUN_ITEM_SUSPENDED_MARKER,
};
use cairn_core::internal::runs::batches::types::RunPayload;
use cairn_core::internal::runs::batches::{types, BatchControl};
use cairn_core::internal::runs::inline_child::{InlineChild, InlineChildMark};
use cairn_core::operator_requests::fenced_command::direct_run::NestedRun;

// WHY: refused before `resolve_batch_items`, so the skill-script resolver never answers about
// a resource the caller did not name.
pub(super) async fn refuse_retired_surface_targets(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &RunPayload,
) -> Result<(), String> {
    for raw_target in payload
        .commands
        .iter()
        .filter_map(|item| item.target.as_deref())
    {
        let Ok(target) =
            cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
                &orch.db, request, raw_target,
            )
            .await
        else {
            continue;
        };
        if let Some(refusal) = cairn_uri::parse_uri(&target)
            .as_ref()
            .and_then(cairn_uri::retired_surface)
        {
            return Err(refusal);
        }
    }
    Ok(())
}

pub async fn handle_run(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    handle_shaped_run(orch, request, Vec::new()).await
}

fn after_notes(
    notes: Vec<cairn_common::call_shape::Note>,
    adjustments: Vec<cairn_common::adjustment::Adjustment>,
) -> Vec<cairn_common::adjustment::Adjustment> {
    notes
        .into_iter()
        .map(|(_, note)| note)
        .chain(adjustments)
        .collect()
}

pub(crate) async fn handle_shaped_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    notes: Vec<cairn_common::call_shape::Note>,
) -> String {
    let (payload, mut adjustments) = match normalize_run_payload(orch, &request.payload) {
        Ok((payload, adjustments)) => (payload, after_notes(notes, adjustments)),
        Err(error) => return run_input_refusal(error),
    };
    let mut normalized = request.clone();
    normalized.payload = payload;
    let mut line = None;
    let reply = handle_normalized_run(orch, &normalized, &mut adjustments, &mut line, None).await;
    with_batch_line(
        run_reply_with_adjustments(reply, &adjustments),
        line.as_ref(),
    )
}

pub(crate) fn is_suspension_marker(text: &str) -> bool {
    text == RUN_BATCH_SUSPENDED_MARKER
        || text == RUN_ITEM_SUSPENDED_MARKER
        || text.starts_with(crate::handlers::owned_wait::WAIT_SUSPENDED_MARKER)
}

fn with_batch_line(reply: String, handle: Option<&cairn_common::read::BatchHandle>) -> String {
    let Some(handle) = handle else {
        return reply;
    };
    match serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply) {
        Ok(mut envelope) if !is_suspension_marker(&envelope.text) => {
            envelope.handle = Some(handle.clone());
            serde_json::to_string(&envelope).expect("run envelope serializes")
        }
        _ => reply,
    }
}

pub(crate) fn normalize_run_payload(
    orch: &Orchestrator,
    raw: &serde_json::Value,
) -> Result<(serde_json::Value, Vec<cairn_common::adjustment::Adjustment>), String> {
    let names = orch.fleet.placement_names();
    let (mut payload, mut adjustments) = cairn_common::run_grammar::normalize_run_input_in(
        raw,
        cairn_common::executor_shorthand::ShorthandScope::Fleet(&names),
    )?;
    let scoped = payload
        .get("commands")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .any(|item| {
            item.get("target")
                .and_then(serde_json::Value::as_str)
                .is_some_and(cairn_common::run_admission::is_scoped_tool_target)
        });
    if !scoped {
        drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
    }
    Ok((payload, adjustments))
}

pub(super) struct NestedCall {
    pub(super) answer: NestedAnswer,
    pub(super) detached: std::sync::OnceLock<String>,
    pub(super) inline: Option<InlineChild>,
    pub(super) mark: std::sync::Mutex<Option<InlineChildMark>>,
    pub(super) handle: std::sync::OnceLock<String>,
}

impl NestedCall {
    fn new(answer: NestedAnswer) -> Self {
        Self {
            answer,
            detached: std::sync::OnceLock::new(),
            inline: None,
            mark: std::sync::Mutex::new(None),
            handle: std::sync::OnceLock::new(),
        }
    }
}

pub(super) fn reply_envelope(reply: String) -> cairn_common::read::RunBatchEnvelope {
    serde_json::from_str(&reply).unwrap_or_else(|_| cairn_common::read::RunBatchEnvelope {
        text: reply,
        images: Vec::new(),
        invalid_input: false,
        data: None,
        over_ceiling: None,
        items: Vec::new(),
        batch: None,
        handle: None,
        timeout_summary: None,
    })
}

// WHY: judged over the whole call before anything runs, so one malformed item never leaves its
// siblings run; `resolve_run_item` enforces the same rules for each item.
pub(super) fn refuse_malformed_items(payload: &RunPayload) -> Result<(), String> {
    for (i, item) in payload.commands.iter().enumerate() {
        if item.wait_for.is_some() {
            continue;
        }
        if item.repl.is_some() {
            if item.command.is_some() || item.target.is_some() {
                return Err(format!(
                    "commands[{i}] has `repl` with `command` or `target`; a REPL send takes inline `code` only"
                ));
            }
            if item.code.is_none() {
                return Err(format!(
                    "commands[{i}] has `repl` but no `code`; a REPL send evaluates inline `code`"
                ));
            }
            if item.interpreter.is_none() {
                return Err(format!(
                    "commands[{i}] has `repl` but no `interpreter`; set it to the REPL's language (python)"
                ));
            }
        }
        let present: Vec<&str> = [
            item.command.as_deref().map(|_| "command"),
            item.target.as_deref().map(|_| "target"),
            item.code.as_deref().map(|_| "code"),
        ]
        .into_iter()
        .flatten()
        .collect();
        match present.as_slice() {
            [] => {
                return Err(format!(
                    "commands[{i}] has none of `command`, `target`, or `code`; provide exactly one"
                ))
            }
            [first, second, ..] => {
                return Err(format!(
                    "commands[{i}] has both `{first}` and `{second}`; provide exactly one of `command`, `target`, or `code`"
                ))
            }
            _ => {}
        }
        if item.code.is_some() && item.interpreter.is_none() {
            return Err(format!(
                "commands[{i}] has `code` but no `interpreter`; set `interpreter` to one of: typescript (ts), javascript (js), python (py)"
            ));
        }
        if item.interpreter.is_some() && item.code.is_none() {
            return Err(format!(
                "commands[{i}] has `interpreter` but no `code`; `interpreter` is only valid with inline `code`"
            ));
        }
        if item.code.is_some() && item.payload.is_some() {
            return Err(format!(
                "commands[{i}] has both `code` and `payload`; inline code takes no payload"
            ));
        }
    }
    match &payload.executor {
        Some(executor) if executor.name.is_some() && executor.os.is_some() => Err(
            "`executor` states `name` or `os`, never both: naming a machine already settles its platform. Usually omit `executor` and let Cairn place the batch".into(),
        ),
        Some(executor) if executor.is_empty() => Err(
            "`executor` must state at least one of `os`, `arch`, `requiredToolchains`, or `name`; omit `executor` entirely to let Cairn place the batch".into(),
        ),
        Some(executor) => executor
            .validate_platform()
            .map_err(|error| format!("`executor`: {error}")),
        None => Ok(()),
    }
}

pub(super) fn wait_item(payload: &RunPayload) -> Option<Result<&types::WaitFor, &'static str>> {
    let item = payload
        .commands
        .iter()
        .find(|item| item.wait_for.is_some())?;
    if item.pinned_metrics.is_some() {
        return Some(Err(
            "commands[0].pinned_metrics: waitFor does not report batch progress",
        ));
    }
    if payload.commands.len() != 1 {
        return Some(Err(
            "A waitFor item must be the only item in its run batch (it suspends the caller).",
        ));
    }
    if payload.branch.is_some() || payload.commit_msg.is_some() {
        return Some(Err(
            "A waitFor run cannot use branch or commit_msg; it is host control flow and does not execute in a worktree.",
        ));
    }
    if payload.sequential.is_some() || payload.stop_on_error.is_some() {
        return Some(Err(
            "A waitFor run cannot use sequential or stop_on_error; the batch contains exactly one control-flow item.",
        ));
    }
    if item.command.is_some()
        || item.target.is_some()
        || item.code.is_some()
        || item.repl.is_some()
        || item.payload.is_some()
        || item.interpreter.is_some()
        || item.timeout.is_some()
        || item.background.is_some()
    {
        return Some(Err(
            "A waitFor item cannot include command, target, code, repl, payload, interpreter, timeout, or background.",
        ));
    }
    item.wait_for.as_ref().map(Ok)
}

#[derive(Debug)]
pub enum InlineChildRun {
    Settled(cairn_common::read::RunBatchEnvelope),
    Detached {
        handle: String,
        envelope: cairn_common::read::RunBatchEnvelope,
    },
    Refused(String),
    Expired(String),
}

pub(super) fn wants_bucket_projection(payload: &RunPayload) -> bool {
    payload
        .buckets
        .as_ref()
        .is_some_and(|buckets| !buckets.is_empty())
}

pub(super) fn suspending_bucket_refusal(payload: &RunPayload) -> Option<&'static str> {
    if !wants_bucket_projection(payload) {
        return None;
    }
    if payload.commands.iter().any(|item| item.wait_for.is_some()) {
        return Some("Bucket projections require a tree-bound batch, not waitFor.");
    }
    crate::handlers::workflows::detect_workflow_target(&payload.commands)
        .map(|_| "Bucket projections require a tree-bound batch, not a workflow target.")
}

fn inline_child_refusal(payload: &RunPayload) -> Option<&'static str> {
    if crate::handlers::workflows::detect_workflow_target(&payload.commands).is_some() {
        return Some(
            "A workflow target starts a workflow node and suspends its caller until the workflow finishes, which a JavaScript cell cannot do. Call it as a top-level `run` item.",
        );
    }
    None
}

// WHY: the caller has already authenticated `child` under the cell's parent call; nothing in
// its payload selects inline mode.
pub async fn handle_inline_child_run(
    orch: &Orchestrator,
    child: &McpCallbackRequest,
    inline: InlineChild,
    notes: Vec<cairn_common::call_shape::Note>,
) -> InlineChildRun {
    let (payload, mut adjustments) = match normalize_run_payload(orch, &child.payload) {
        Ok((payload, adjustments)) => (payload, after_notes(notes, adjustments)),
        Err(error) => return InlineChildRun::Refused(error),
    };
    let mut normalized = child.clone();
    normalized.payload = payload;
    if normalized.payload.get("from").is_some() {
        return InlineChildRun::Refused(
            "A recorded call (`from`) cannot be sent again inside a JavaScript cell. Call `run({from})` at top level.".into(),
        );
    }
    let parsed: RunPayload = match parse_payload(&normalized) {
        Ok(parsed) => parsed,
        Err(error) => return InlineChildRun::Refused(error),
    };
    if let Some(refusal) =
        inline_child_refusal(&parsed).or_else(|| suspending_bucket_refusal(&parsed))
    {
        return InlineChildRun::Refused(refusal.into());
    }
    if let Some(wait) = wait_item(&parsed) {
        let wait = match wait {
            Ok(wait) => wait,
            Err(refusal) => return InlineChildRun::Refused(refusal.into()),
        };
        use crate::handlers::owned_wait::{handle_inline_child_wait, InlineChildWait};
        return match handle_inline_child_wait(orch, &normalized, wait, inline).await {
            InlineChildWait::Fired(text) => InlineChildRun::Settled(reply_envelope(
                run_reply_with_adjustments(run_envelope(text, Vec::new()), &adjustments),
            )),
            InlineChildWait::Refused(refusal) => InlineChildRun::Refused(refusal),
            InlineChildWait::Expired(text) => InlineChildRun::Expired(text),
        };
    }
    let mark = match inline.mark(child) {
        Ok(mark) => mark,
        Err(refusal) => return InlineChildRun::Refused(refusal),
    };
    let call = NestedCall {
        inline: Some(inline),
        mark: std::sync::Mutex::new(Some(mark)),
        ..NestedCall::new(NestedAnswer::InlineChild)
    };
    let mut batch_handle = None;
    let reply = handle_normalized_run(
        orch,
        &normalized,
        &mut adjustments,
        &mut batch_handle,
        Some(&call),
    )
    .await;
    let mut envelope = reply_envelope(run_reply_with_adjustments(reply, &adjustments));
    envelope.handle = batch_handle;
    let suspended = is_suspension_marker(&envelope.text);
    match (call.detached.into_inner(), call.handle.into_inner()) {
        (Some(handle), _) => InlineChildRun::Detached { handle, envelope },
        (None, Some(handle)) if suspended => InlineChildRun::Detached { handle, envelope },
        (None, None) if suspended => InlineChildRun::Expired(
            "The batch handed off without a handle this cell can read; its result was not returned here.".into(),
        ),
        (None, None) => InlineChildRun::Refused(envelope.text),
        _ if envelope.invalid_input => InlineChildRun::Refused(envelope.text),
        _ => InlineChildRun::Settled(envelope),
    }
}

// WHY: the request carries no tool use id, so the batch is never correlated with, steered
// through, or parked on its carrying call.
pub async fn handle_nested_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    answer: NestedAnswer,
) -> NestedRun {
    let call = NestedCall::new(answer);
    let reply = match normalize_run_payload(orch, &request.payload) {
        Ok((payload, mut adjustments)) => {
            let mut normalized = request.clone();
            normalized.payload = payload;
            let reply =
                handle_normalized_run(orch, &normalized, &mut adjustments, &mut None, Some(&call))
                    .await;
            run_reply_with_adjustments(reply, &adjustments)
        }
        Err(error) => run_input_refusal(error),
    };
    NestedRun {
        envelope: reply_envelope(reply),
        detached: call.detached.into_inner(),
    }
}

pub(super) fn unresumable_reason(
    control: &BatchControl,
    request: &McpCallbackRequest,
) -> &'static str {
    match control.nested.get() {
        Some(NestedAnswer::InlineChild) => INLINE_CHILD_DETACHED,
        Some(_) => NESTED_IN_WRITE,
        None if !request.is_model_facing() => SCRIPT_CANNOT_PARK,
        None => NO_RESUMABLE_CALL,
    }
}

pub(super) fn background_reason(control: &BatchControl) -> &'static str {
    match control.nested.get() {
        Some(NestedAnswer::HandleAtOnce) => FILED_WITHOUT_WAIT,
        _ => BACKGROUND_REQUESTED,
    }
}
