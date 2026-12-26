use cairn_common::protocol::{CallbackRequest, DispatchOrigin};

// WHY: Codex stamps a thread even on non-pooled calls; discard it so that it cannot reattribute the authenticated run.
pub fn bind_request_to_run(request: &mut CallbackRequest, run_id: &str) -> Result<(), String> {
    request.thread_id = None;
    match request
        .run_id
        .as_deref()
        .filter(|claimed| !claimed.is_empty())
    {
        Some(claimed) if claimed != run_id => Err(format!(
            "this credential speaks for run {run_id}, and the request claims run {claimed}"
        )),
        _ => {
            request.run_id = Some(run_id.to_string());
            request.origin = Some(DispatchOrigin::RunCredential);
            Ok(())
        }
    }
}

pub const RUN_LESS_TOOLS: &[&str] = &[
    "read_batch",
    "search",
    "read_resource",
    "read_issue_resource",
    "watch",
    "process_info",
];

fn lone_append(
    request: &CallbackRequest,
) -> Option<(cairn_uri::CairnResource, &serde_json::Value)> {
    if request.tool != "write" {
        return None;
    }
    let batch = request.payload.as_object()?;
    let unset = |key: &str, value: &serde_json::Value| {
        key == "changes"
            || key == cairn_common::protocol::CALLBACK_ORIGIN_KEY
            || value.is_null()
            || (key != "commit_msg" && *value == serde_json::Value::Bool(false))
    };
    if !batch.iter().all(|(key, value)| unset(key, value)) {
        return None;
    }
    let [change] = batch.get("changes")?.as_array()?.as_slice() else {
        return None;
    };
    let change = change.as_object()?;
    if change
        .keys()
        .any(|key| !matches!(key.as_str(), "target" | "mode" | "payload"))
        || change.get("mode")?.as_str()? != "append"
    {
        return None;
    }
    let target = cairn_uri::parse_uri(change.get("target")?.as_str()?)?;
    Some((target, change.get("payload")?))
}

fn lone_content_append(request: &CallbackRequest) -> Option<cairn_uri::CairnResource> {
    let (target, payload) = lone_append(request)?;
    let payload = payload.as_object()?;
    (payload.len() == 1 && payload.get("content").is_some_and(|c| c.is_string())).then_some(target)
}

pub fn is_message_collection(target: &cairn_uri::CairnResource) -> bool {
    use cairn_uri::CairnResource as R;
    match target {
        R::IssueMessages { .. } | R::NodeMessages { .. } | R::TaskMessages { .. } => true,
        R::Thread { path, .. } => matches!(
            path.iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .as_slice(),
            ["messages"] | ["task", _, "messages"]
        ),
        _ => false,
    }
}

fn hold_run_less(
    request: &mut CallbackRequest,
    holder: &str,
    also_admits: impl Fn(&CallbackRequest) -> bool,
) -> Result<(), String> {
    request.thread_id = None;
    if let Some(claimed) = request
        .run_id
        .as_deref()
        .filter(|claimed| !claimed.is_empty())
    {
        return Err(format!(
            "{holder} speaks for no run, and the request claims run {claimed}"
        ));
    }
    let admitted = RUN_LESS_TOOLS.contains(&request.tool.as_str())
        || lone_content_append(request).is_some_and(|target| is_message_collection(&target))
        || also_admits(request);
    if !admitted {
        return Err(format!(
            "{holder} speaks for no run: it can read cairn:// resources, watch, and post a \
             message to a /messages collection, not make this `{}` call. Make it from a Cairn \
             run, or as the operator in the desktop app",
            request.tool
        ));
    }
    request.run_id = None;
    request.origin = Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal);
    Ok(())
}

pub fn hold_to_machine_credential(request: &mut CallbackRequest) -> Result<(), String> {
    hold_run_less(request, "the machine credential", |_| false)
}

pub fn hold_to_run_less_process(request: &mut CallbackRequest) -> Result<(), String> {
    hold_run_less(request, "this process", |request| {
        lone_append(request).is_some_and(|(target, payload)| {
            matches!(target, cairn_uri::CairnResource::DevLaunchTicket)
                && payload
                    .as_object()
                    .is_some_and(|payload| payload.is_empty())
        })
    })
}

pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |difference, (l, r)| difference | (l ^ r))
        == 0
}
