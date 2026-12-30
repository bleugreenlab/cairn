use super::resolve;
use super::resolve::resolve_run_item;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::settlement::{
    RUN_BATCH_SUSPENDED_MARKER, RUN_ITEM_SUSPENDED_MARKER,
};
use cairn_core::internal::runs::batches::types::{RunPayload, RunSpec};

// WHY: judged here, not in `run_grammar`, because `CellCommandClass` is executor-wire
// vocabulary the grammar does not name.
pub(super) fn drop_classes_that_do_not_raise(
    payload: &mut serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    drop_call_class_that_does_not_raise(payload, adjustments);
    let Some(call) = payload.as_object_mut() else {
        return;
    };
    let Some(items) = call
        .get_mut("commands")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    drop_item_classes_that_do_not_raise(items, adjustments);
}

// WHY: `rerun` calls this alone, so a re-run's class is judged once its items are known.
fn drop_call_class_that_does_not_raise(
    payload: &mut serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    use cairn_common::executor_protocol::CellCommandClass;
    let Some(call) = payload.as_object_mut() else {
        return;
    };
    let classified = call
        .get("commands")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| item.get("command").and_then(serde_json::Value::as_str))
        .map(CellCommandClass::classify)
        .fold(CellCommandClass::Other, CellCommandClass::heavier);
    if let Some(admission) = call
        .get_mut("admission")
        .and_then(serde_json::Value::as_object_mut)
    {
        let stated = admission
            .get("class")
            .and_then(serde_json::Value::as_str)
            .and_then(CellCommandClass::from_wire_name);
        if let Some(stated) = stated.filter(|stated| stated.rank() <= classified.rank()) {
            admission.remove("class");
            adjustments.push(cairn_common::adjustment::Adjustment::new(
                "admission.class",
                format!("`{}`", stated.as_str()),
                format!(
                    "no class (the batch's commands classify as {})",
                    classified.as_str()
                ),
                "a stated class only raises what the commands classify as",
            ));
            if admission.is_empty() {
                call.remove("admission");
            }
        }
    }
}

fn drop_item_classes_that_do_not_raise(
    items: &mut [serde_json::Value],
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    use cairn_common::executor_protocol::CellCommandClass;
    for (index, item) in items.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        let Some(command) = item
            .get("command")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        let Some(admission) = item
            .get_mut("admission")
            .and_then(serde_json::Value::as_object_mut)
        else {
            continue;
        };
        let Some(stated) = admission
            .get("class")
            .and_then(serde_json::Value::as_str)
            .and_then(CellCommandClass::from_wire_name)
        else {
            continue;
        };
        let classified = CellCommandClass::classify(&command);
        if stated.rank() > classified.rank() {
            continue;
        }
        admission.remove("class");
        adjustments.push(cairn_common::adjustment::Adjustment::new(
            format!("commands[{index}].admission.class"),
            format!("`{}`", stated.as_str()),
            format!(
                "no class (the command classifies as {})",
                classified.as_str()
            ),
            "a stated class only raises what the command classifies as",
        ));
        if admission.is_empty() {
            item.remove("admission");
        }
    }
}

pub(super) async fn resolve_batch_items(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_context: Option<&cairn_core_base::run_context::RunContext>,
    payload: &RunPayload,
) -> Vec<(String, Result<RunSpec, String>)> {
    let mut resolved = Vec::with_capacity(payload.commands.len());
    for item in &payload.commands {
        resolved.push(resolve_run_item(orch, request, run_context, item).await);
    }
    resolve::carry_call_admission(
        &mut resolved,
        payload.admission,
        payload.sequential.unwrap_or(false),
    );
    resolved
}

// WHY: notes follow the output, so image byte anchors and failure openings stay valid.
pub(super) fn run_reply_with_adjustments(
    reply: String,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    if adjustments.is_empty() {
        return reply;
    }
    match serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply) {
        Ok(mut envelope) => {
            if envelope.text == RUN_BATCH_SUSPENDED_MARKER
                || envelope.text == RUN_ITEM_SUSPENDED_MARKER
                || envelope
                    .text
                    .starts_with(crate::handlers::owned_wait::WAIT_SUSPENDED_MARKER)
            {
                return reply;
            }
            envelope.text = cairn_common::adjustment::with_summary(envelope.text, adjustments);
            serde_json::to_string(&envelope).expect("run envelope serializes")
        }
        Err(_) => cairn_common::adjustment::with_summary(reply, adjustments),
    }
}
