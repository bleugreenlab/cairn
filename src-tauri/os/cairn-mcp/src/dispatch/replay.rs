use cairn_common::adjustment::Adjustment;
use cairn_common::protocol::CALLBACK_ORIGIN_KEY;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::node_owner;
use cairn_core::internal::runs::batches::ledger;
use cairn_core::internal::runs::batches::types::{RunPatch, ScopedToolSnapshot};
use cairn_core::internal::runs::owned_wait::{resolve_batch_handle, BatchHandleUse};
use cairn_core_base::resource_support::home;
use cairn_core_base::text_edits::text_replacement::TextReplacement;
use cairn_db::storage::tool_calls::{self, CallStatus, ItemOutcome, StoredPayload, Verb};
use cairn_uri::CairnResource;
use serde_json::{Map, Value};

const REPLAY_KEYS: [&str; 4] = ["from", "patch", "drop", "only"];

tokio::task_local! {
    static REPLAY: std::sync::Mutex<Option<ReplayContext>>;
}

#[derive(Debug, Default)]
pub(crate) struct ReplayContext {
    pub sent: Value,
    pub source_uri: String,
    pub canonical_source: String,
    pub source_batch: Option<String>,
    pub patches: Vec<RunPatch>,
    pub snapshots: Vec<Option<ScopedToolSnapshot>>,
    pub adjustments: Vec<Adjustment>,
}

#[derive(Debug)]
pub(crate) struct Replay {
    pub payload: Value,
    pub context: ReplayContext,
}

pub(crate) async fn scope<F: std::future::Future>(
    context: Option<ReplayContext>,
    work: F,
) -> F::Output {
    REPLAY.scope(std::sync::Mutex::new(context), work).await
}

// WHY: only the first handler of a dispatched call takes it, so a write or batch nested inside
// that call never inherits the outer call's identity.
pub(crate) fn take() -> Option<ReplayContext> {
    REPLAY
        .try_with(|slot| slot.lock().unwrap_or_else(|p| p.into_inner()).take())
        .ok()
        .flatten()
}

struct Source {
    verb: Verb,
    payload: Value,
    status: CallStatus,
    items: Vec<ItemOutcome>,
    changed_state: bool,
    batch: Option<String>,
    canonical: String,
}

impl Source {
    fn outcome(&self, index: usize) -> ItemOutcome {
        self.items.get(index).copied().unwrap_or(match self.status {
            CallStatus::Succeeded => ItemOutcome::Succeeded,
            CallStatus::Refused | CallStatus::Failed => ItemOutcome::NotStarted,
            CallStatus::Open | CallStatus::Partial | CallStatus::Interrupted => {
                ItemOutcome::Unconfirmed
            }
        })
    }
}

pub(crate) async fn expand(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<Replay>, String> {
    let (Some(verb), Some(call)) = (Verb::of_tool(&request.tool), request.payload.as_object())
    else {
        return Ok(None);
    };
    let Some(from) = call.get("from") else {
        // WHY: `run` normalizes near-miss spellings first and refuses these keys itself.
        return match REPLAY_KEYS.iter().find(|key| call.contains_key(**key)) {
            Some(key) if verb != Verb::Run => Err(format!(
                "`{key}` goes only beside `from`, which names the recorded call it applies to: `{}({{from:\"cairn:~/calls/<n>\", {key}:...}})`. Nothing ran.",
                verb.as_str()
            )),
            _ => Ok(None),
        };
    };
    let from = from
        .as_str()
        .map(str::trim)
        .filter(|from| !from.is_empty())
        .ok_or("`from` must be the address of a recorded call, such as `cairn:~/calls/12`. Nothing ran.")?
        .to_string();
    for key in [verb.items_key(), "js"] {
        if call.contains_key(key) {
            return Err(format!(
                "A call takes `{key}` or `from`, never both: `from` sends a recorded call again (edit it with `patch`), and `{key}` makes a new one. Nothing ran."
            ));
        }
    }
    let mut adjustments = Vec::new();
    let mut call = if verb == Verb::Run {
        let (normalized, adjusted) =
            crate::handlers::run::normalize_run_payload(orch, &request.payload)?;
        adjustments.extend(adjusted);
        normalized
    } else {
        request.payload.clone()
    };
    let mut source = load(orch, request, &from).await?;
    if source.verb != verb {
        return Err(format!(
            "`{from}` is a `{0}` call, so send it again with `{0}`. Nothing ran.",
            source.verb.as_str()
        ));
    }
    let options = call.as_object_mut().expect("checked above");
    let origin = options.remove(CALLBACK_ORIGIN_KEY);
    options.remove("from");
    if verb == Verb::Run && !options.contains_key("buckets") {
        let source_home = source
            .canonical
            .rsplit_once("/calls/")
            .or_else(|| source.canonical.rsplit_once("/batches/"))
            .map(|(home, _)| home);
        resolve_inherited_buckets(&mut source.payload, source_home)?;
    }
    let patches = parse_patches(options.remove("patch"))?;
    let drop = options.remove("drop");
    let only = options.remove("only");
    let batch = source.batch.clone();
    let canonical_source = source.canonical.clone();
    let (mut payload, snapshots) = rebuild(
        source,
        options,
        &patches,
        drop.as_ref(),
        only.as_ref(),
        &from,
        &mut adjustments,
    )?;
    if let (Some(origin), Some(fields)) = (origin, payload.as_object_mut()) {
        fields.insert(CALLBACK_ORIGIN_KEY.to_string(), origin);
    }
    Ok(Some(Replay {
        payload,
        context: ReplayContext {
            sent: request.payload.clone(),
            source_uri: from,
            canonical_source,
            source_batch: batch,
            patches,
            snapshots,
            adjustments,
        },
    }))
}

async fn load(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    from: &str,
) -> Result<Source, String> {
    let (context, _) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| {
            format!("`from` is resolved against the agent run that sends it, and this call belongs to none, so `{from}` cannot be found. Nothing ran.")
        })?;
    let owner_home = cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
        .await
        .ok();
    let expanded = if home::is_home_relative_target(from) {
        owner_home
            .as_deref()
            .and_then(|owner| home::resolve_home_relative_against(owner, from))
            .ok_or_else(|| format!("`{from}` does not resolve from this call's home; use the call's full address. Nothing ran."))?
    } else {
        from.to_string()
    };
    let resource = cairn_uri::parse_uri(expanded.trim_end_matches('/'))
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok());
    let canonical = resource
        .as_ref()
        .map(CairnResource::to_uri)
        .unwrap_or_default();
    let (project, number, exec_seq, node_id, task_name, call) = match resource {
        Some(CairnResource::NodeCall {
            project,
            number,
            exec_seq,
            node_id,
            call,
        }) => (project, number, exec_seq, node_id, None, call),
        Some(CairnResource::TaskCall {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            call,
        }) => (project, number, exec_seq, node_id, Some(task_name), call),
        Some(
            CairnResource::NodeBatch { .. }
            | CairnResource::TaskBatch { .. }
            | CairnResource::ProjectRequest { .. },
        ) => {
            let batch = resolve_batch_handle(
                orch,
                from,
                owner_home.as_deref(),
                &context.project_key,
                BatchHandleUse::Rerun,
            )
            .await?;
            let db = orch.db.for_project(&batch.project).await;
            let recorded = tool_calls::by_batch(&db, &batch.request_id)
                .await
                .map_err(|error| format!("`{from}` could not be read: {error}. Nothing ran."))?;
            return match recorded {
                Some(recorded) => source_of(orch, request, &db, recorded, from, batch.uri).await,
                // WHY: a batch received before every run was a recorded call has only its payload.
                None => Ok(Source {
                    verb: Verb::Run,
                    payload: batch_payload(orch, request, &db, &batch.request_id, from).await?,
                    status: CallStatus::Open,
                    items: Vec::new(),
                    changed_state: false,
                    batch: Some(batch.request_id),
                    canonical: batch.uri,
                }),
            };
        }
        _ => {
            return Err(format!(
                "`{from}` is not a recorded call. `from` takes a call's address, such as `cairn:~/calls/12` or another node's `.../calls/<n>`. Nothing ran."
            ))
        }
    };
    if !project.eq_ignore_ascii_case(&context.project_key) {
        return Err(format!(
            "`{from}` belongs to project `{project}`, and only calls of your own project, `{}`, can be sent again. Nothing ran.",
            context.project_key
        ));
    }
    let db = orch.db.for_project(&project).await;
    let job_id = node_owner::resolve_node_or_task_job_id_for_read(
        &db,
        &project,
        number,
        exec_seq,
        &node_id,
        task_name.as_deref(),
    )
    .await?;
    let unreadable = |error: cairn_core_base::storage::DbError| {
        format!("`{from}` could not be read: {error}. Nothing ran.")
    };
    let Some(recorded) = tool_calls::by_number(&db, &job_id, i64::from(call))
        .await
        .map_err(unreadable)?
    else {
        let highest = tool_calls::highest_number(&db, &job_id)
            .await
            .map_err(unreadable)?;
        return Err(if i64::from(call) <= highest {
            format!("`{from}` has expired: a `run`, or a call with an item that did not succeed, is kept 14 days, and any other 2. Make the call again in full. Nothing ran.")
        } else {
            format!("No call {call} is recorded there; the newest is {highest}. Nothing ran.")
        });
    };
    source_of(orch, request, &db, recorded, from, canonical).await
}

async fn source_of(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &cairn_core_base::storage::LocalDb,
    recorded: tool_calls::ToolCall,
    from: &str,
    canonical: String,
) -> Result<Source, String> {
    let verb = Verb::of_tool(&recorded.verb).expect("the table checks its verbs");
    let payload = match recorded.payload {
        StoredPayload::Stored(payload) => payload,
        StoredPayload::OnBatch(ref request_id) => {
            batch_payload(orch, request, db, request_id, from).await?
        }
        StoredPayload::OverCap => {
            return Err(format!(
                "`{from}` was {} KiB, over the {} KiB Cairn keeps, so only its size was recorded. Make the call again in full. Nothing ran.",
                recorded.payload_bytes / 1024,
                tool_calls::PAYLOAD_CAP_BYTES / 1024
            ))
        }
        StoredPayload::CarriedCredential => {
            return Err(format!(
                "`{from}` was refused for carrying a credential, so what it asked for was not kept. Make the call again without the credential. Nothing ran."
            ))
        }
        StoredPayload::Quarantined(incident) => {
            return Err(format!(
                "`{from}` cannot be sent again: {} Nothing ran.",
                cairn_db::storage::quarantine::withheld_notice(&incident)
            ))
        }
    };
    Ok(Source {
        verb,
        payload,
        status: recorded.status,
        items: recorded.items,
        changed_state: recorded.changed_state,
        batch: recorded.batch_request_id,
        canonical,
    })
}

async fn batch_payload(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &cairn_core_base::storage::LocalDb,
    request_id: &str,
    from: &str,
) -> Result<Value, String> {
    let stored = match ledger::load_payload(db, request_id).await? {
        ledger::StoredPayload::Stored { payload, .. } => *payload,
        ledger::StoredPayload::OverCap { bytes } => {
            return Err(format!(
                "`{from}` was {} KiB, over the {} KiB Cairn keeps, so only its size was recorded. Send its commands again with `commands`. Nothing ran.",
                bytes / 1024,
                ledger::PAYLOAD_CAP_BYTES / 1024
            ))
        }
        ledger::StoredPayload::Withheld { incident } => {
            return Err(format!(
                "`{from}` cannot be sent again: {} Nothing ran.",
                cairn_db::storage::quarantine::withheld_notice(&incident)
            ))
        }
        ledger::StoredPayload::Absent => {
            return Err(format!(
                "`{from}` has expired: what a batch ran is kept 14 days. Send its commands again with `commands`. Nothing ran."
            ))
        }
    };
    crate::handlers::run::authorize_replay(orch, request, &stored).await?;
    let mut payload = serde_json::to_value(stored).map_err(|error| error.to_string())?;
    strip_nulls(&mut payload);
    if let Some(items) = payload.get_mut("commands").and_then(Value::as_array_mut) {
        items.iter_mut().for_each(strip_nulls);
    }
    Ok(payload)
}

fn resolve_inherited_buckets(payload: &mut Value, source_home: Option<&str>) -> Result<(), String> {
    if let Some(buckets) = payload.get_mut("buckets").and_then(Value::as_array_mut) {
        for projection in buckets {
            let Some(uri) = projection.get("uri").and_then(Value::as_str) else {
                continue;
            };
            if !home::is_home_relative_target(uri) {
                continue;
            }
            let canonical = source_home
                .and_then(|source| home::resolve_home_relative_against(source, uri))
                .ok_or_else(|| {
                    format!("Cannot resolve inherited bucket URI {uri:?} at the original call's home; pass buckets with a full URI.")
                })?;
            projection["uri"] = Value::String(canonical);
        }
    }
    Ok(())
}

fn strip_nulls(value: &mut Value) {
    if let Some(fields) = value.as_object_mut() {
        fields.retain(|_, value| !value.is_null());
    }
}

fn parse_patches(patch: Option<Value>) -> Result<Vec<RunPatch>, String> {
    let Some(patch) = patch else {
        return Ok(Vec::new());
    };
    let patches: Vec<RunPatch> = serde_json::from_value(patch).map_err(|error| {
        format!("`patch` is a list of `{{old_string, new_string, replace_all?, item?}}`: {error}. Nothing ran.")
    })?;
    match patches.iter().position(|edit| edit.old_string.is_empty()) {
        Some(index) => Err(format!(
            "patch[{index}].old_string is empty; name the text to replace. Nothing ran."
        )),
        None => Ok(patches),
    }
}

#[allow(clippy::too_many_arguments)]
fn rebuild(
    source: Source,
    options: &mut Map<String, Value>,
    patches: &[RunPatch],
    drop: Option<&Value>,
    only: Option<&Value>,
    from: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Result<(Value, Vec<Option<ScopedToolSnapshot>>), String> {
    match source.verb {
        Verb::Run => {}
        Verb::Write => {
            const WRITE_OPTIONS: [&str; 4] =
                ["commit_msg", "atomic", "preview", "conflict_markers_reason"];
            refuse_unknown(options, &WRITE_OPTIONS)?;
        }
        Verb::Read | Verb::Search => refuse_unknown(options, &[])?,
    }
    let key = source.verb.items_key();
    let mut payload = source.payload.clone();
    let fields = payload.as_object_mut().ok_or_else(|| {
        format!("`{from}` did not record an object, so it cannot be sent again. Nothing ran.")
    })?;
    let mut items: Option<Vec<(usize, Value)>> = match fields.remove(key) {
        Some(Value::Array(items)) => Some(items.into_iter().enumerate().collect()),
        Some(other) => {
            fields.insert(key.to_string(), other);
            None
        }
        None => None,
    };
    let mut snapshots = Vec::new();
    match &mut items {
        Some(items) => {
            let kept = select(&source, items.len(), drop, only, from, adjustments)?;
            items.retain(|(index, _)| kept.contains(index));
            // WHY: taken before any patch applies, so an edit cannot forge a tool's authority.
            if source.verb == Verb::Run {
                snapshots = items
                    .iter_mut()
                    .map(|(_, item)| take_snapshot(item, from))
                    .collect::<Result<_, _>>()?;
            }
        }
        None => whole_call_guard(&source, fields.contains_key("js"), drop, only, from)?,
    }
    // WHY: a patch may only match what will be sent, so what this call drops or replaces goes first.
    let timeout = if source.verb == Verb::Run {
        drop_uninherited(fields, items.as_mut(), options, from, adjustments)
    } else {
        None
    };
    for key in options.keys() {
        fields.remove(key);
    }
    for (index, edit) in patches.iter().enumerate() {
        apply_patch(fields, items.as_mut(), key, edit).map_err(|why| {
            format!("patch[{index}] did not apply: {why} Nothing ran. Read `{from}` to see what it sent.")
        })?;
    }
    if let Some(timeout) = timeout {
        for (_, item) in items.iter_mut().flatten() {
            if let Some(item) = item.as_object_mut() {
                item.insert("timeout".into(), timeout.clone());
            }
        }
    }
    fields.append(options);
    if let Some(items) = items {
        let items = items.into_iter().map(|(_, item)| item).collect();
        fields.insert(key.to_string(), Value::Array(items));
    }
    Ok((payload, snapshots))
}

fn take_snapshot(item: &mut Value, from: &str) -> Result<Option<ScopedToolSnapshot>, String> {
    item.as_object_mut()
        .and_then(|item| item.remove("scoped_tool"))
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| {
            format!("`{from}` holds an unreadable tool snapshot: {error}. Nothing ran.")
        })
}

fn refuse_unknown(options: &Map<String, Value>, known: &[&str]) -> Result<(), String> {
    let accepted: Vec<String> = ["patch", "drop", "only"]
        .iter()
        .chain(known)
        .map(|key| format!("`{key}`"))
        .collect();
    match options
        .keys()
        .find(|key| !known.contains(&key.as_str()) && *key != "toolSummary")
    {
        Some(key) => Err(format!(
            "`{key}` is not an option of this call. Beside `from` it takes {}. Nothing ran.",
            accepted.join(", ")
        )),
        None => Ok(()),
    }
}

enum Only {
    All,
    Failed,
    Items(Vec<usize>),
}

fn indices(key: &str, value: &Value, count: usize) -> Result<Vec<usize>, String> {
    let listed = value
        .as_array()
        .and_then(|items| {
            items
                .iter()
                .map(|item| item.as_u64().and_then(|index| usize::try_from(index).ok()))
                .collect::<Option<Vec<_>>>()
        })
        .ok_or_else(|| {
            format!("`{key}` lists the recorded call's items by number, from 0. Nothing ran.")
        })?;
    match listed.iter().find(|index| **index >= count) {
        Some(index) => Err(format!(
            "`{key}` names item {index}, and the recorded call has {count} (numbered from 0). Nothing ran."
        )),
        None => Ok(listed),
    }
}

fn parse_only(value: &Value, count: usize) -> Result<Only, String> {
    match value.as_str() {
        Some("all") => Ok(Only::All),
        Some("failed") => Ok(Only::Failed),
        Some(other) => Err(format!(
            "`only` is \"failed\", \"all\" or a list of item numbers, not \"{other}\". Nothing ran."
        )),
        None => indices("only", value, count).map(Only::Items),
    }
}

fn listed(indices: &[usize]) -> String {
    let numbers: Vec<String> = indices.iter().map(usize::to_string).collect();
    match numbers.as_slice() {
        [one] => format!("item {one}"),
        _ => format!("items {}", numbers.join(", ")),
    }
}

fn select(
    source: &Source,
    count: usize,
    drop: Option<&Value>,
    only: Option<&Value>,
    from: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Result<Vec<usize>, String> {
    if drop.is_some() && only.is_some() {
        return Err("A replay takes `drop` or `only`, never both. Nothing ran.".into());
    }
    let with = |wanted: &[ItemOutcome], among: &[usize]| -> Vec<usize> {
        among
            .iter()
            .copied()
            .filter(|index| wanted.contains(&source.outcome(*index)))
            .collect()
    };
    let all: Vec<usize> = (0..count).collect();
    let write = source.verb == Verb::Write;
    let kept = match only.map(|only| parse_only(only, count)).transpose()? {
        Some(Only::All) => return Ok(all),
        Some(Only::Items(items)) if items.is_empty() => {
            return Err("`only` names no item. Nothing ran.".into())
        }
        Some(Only::Items(items)) => {
            return Ok(all.into_iter().filter(|i| items.contains(i)).collect())
        }
        Some(Only::Failed) => {
            let mut wanted = vec![ItemOutcome::Failed, ItemOutcome::NotStarted];
            if write {
                let unconfirmed = with(&[ItemOutcome::Unconfirmed], &all);
                if !unconfirmed.is_empty() {
                    adjustments.push(Adjustment::new(
                        "only",
                        "\"failed\"",
                        format!("without {}", listed(&unconfirmed)),
                        "Cairn cannot tell whether those took effect; read their targets, then name them in `only` to send them",
                    ));
                }
            } else {
                wanted.push(ItemOutcome::Unconfirmed);
            }
            let failed = with(&wanted, &all);
            if failed.is_empty() {
                return Err(format!(
                    "`{from}` has no failed item to send again. Nothing ran."
                ));
            }
            return Ok(failed);
        }
        None => match drop {
            Some(drop) => {
                let dropped = indices("drop", drop, count)?;
                all.into_iter().filter(|i| !dropped.contains(i)).collect()
            }
            None => all,
        },
    };
    if kept.is_empty() {
        return Err("`drop` leaves no item to send. Nothing ran.".into());
    }
    if write {
        let applied = with(&[ItemOutcome::Applied], &kept);
        if !applied.is_empty() {
            return Err(format!(
                "`{from}` already applied {}, and sending it again would apply that twice. Pass `only:\"failed\"` for the items that did not apply, `drop` or `only` with item numbers to choose them, or `only:\"all\"` to repeat everything. Nothing ran.",
                listed(&applied)
            ));
        }
        let unconfirmed = with(&[ItemOutcome::Unconfirmed], &kept);
        if !unconfirmed.is_empty() {
            return Err(format!(
                "Cairn cannot tell whether {} of `{from}` took effect. Read the target first, then name the items to send in `only`, or pass `only:\"all\"`. Nothing ran.",
                listed(&unconfirmed)
            ));
        }
    }
    Ok(kept)
}

fn whole_call_guard(
    source: &Source,
    js: bool,
    drop: Option<&Value>,
    only: Option<&Value>,
    from: &str,
) -> Result<(), String> {
    let all = only.and_then(Value::as_str) == Some("all");
    if drop.is_some() || (only.is_some() && !all) {
        return Err(format!(
            "`{from}` has no items to choose from; it is sent again whole. Nothing ran."
        ));
    }
    if !js || source.verb != Verb::Run || all {
        return Ok(());
    }
    if source.changed_state {
        return Err(format!(
            "The JavaScript in `{from}` made changes before it ended, and running it again would repeat them. Check what it changed, then pass `only:\"all\"`. Nothing ran."
        ));
    }
    if matches!(source.status, CallStatus::Open | CallStatus::Interrupted) {
        return Err(format!(
            "Cairn has no outcome for the JavaScript in `{from}`, so it may have made changes. Check first, then pass `only:\"all\"`. Nothing ran."
        ));
    }
    Ok(())
}

fn drop_uninherited(
    fields: &mut Map<String, Value>,
    items: Option<&mut Vec<(usize, Value)>>,
    options: &mut Map<String, Value>,
    from: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Option<Value> {
    fields.remove("commit_msg");
    fields.remove("conflict_markers_reason");
    if options.contains_key("commit_msg") && !options.contains_key("branch") {
        if let Some(inherited) = fields.remove("branch") {
            adjustments.push(Adjustment::new(
                "branch",
                format!(
                    "`{}` (inherited from {from})",
                    inherited.as_str().unwrap_or_default()
                ),
                "none",
                "this call commits, and a branch run is verdict-only",
            ));
        }
    }
    let mut none = Vec::new();
    let items = items.unwrap_or(&mut none);
    let timeout = options.remove("timeout");
    if timeout.is_some() {
        for (_, item) in items.iter_mut() {
            if let Some(item) = item.as_object_mut() {
                item.remove("timeout");
            }
        }
    }
    let machine_service = items.iter().any(|(_, item)| {
        item.get("target")
            .and_then(Value::as_str)
            .is_some_and(|target| target.starts_with("cairn://mcp/"))
    });
    if options.contains_key("executor") || machine_service {
        return timeout;
    }
    let Some(Value::Object(inherited)) = fields.get("executor").cloned() else {
        return timeout;
    };
    if !inherited.contains_key("name") {
        return timeout;
    }
    let mut placed = inherited.clone();
    placed.remove("name");
    placed.retain(|_, value| value.as_array().is_none_or(|list| !list.is_empty()));
    let placed = (!placed.is_empty()).then_some(Value::Object(placed));
    adjustments.push(Adjustment::new(
        "executor",
        format!("{} (inherited from {from})", Value::Object(inherited)),
        placed.as_ref().map_or_else(|| "none".to_string(), Value::to_string),
        "a re-run is placed across the fleet rather than pinned to the source batch's machine; pass executor:{name:\"...\"} on this call to reproduce on that host",
    ));
    fields.remove("executor");
    if let Some(placed) = placed {
        fields.insert("executor".into(), placed);
    }
    timeout
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Key,
    Text,
}

type Edit<'a> = dyn FnMut(Place, &str, &str) -> Option<String> + 'a;

fn walk(value: &mut Value, label: &str, edit: &mut Edit<'_>) -> Result<(), String> {
    match value {
        Value::String(text) => {
            if let Some(edited) = edit(Place::Text, label, text) {
                *text = edited;
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                walk(item, &format!("{label}[{index}]"), edit)?;
            }
        }
        Value::Object(fields) => walk_fields(fields, label, edit)?,
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
    Ok(())
}

fn walk_fields(
    fields: &mut Map<String, Value>,
    label: &str,
    edit: &mut Edit<'_>,
) -> Result<(), String> {
    let keys: Vec<String> = fields.keys().cloned().collect();
    for key in keys {
        let at = if label.is_empty() {
            key.clone()
        } else {
            format!("{label}.{key}")
        };
        if let Some(value) = fields.get_mut(&key) {
            walk(value, &at, edit)?;
        }
        if let Some(renamed) = edit(Place::Key, &at, &key) {
            if renamed.is_empty() || fields.contains_key(&renamed) {
                return Err(format!(
                    "renaming the key `{at}` to `{renamed}` would {}.",
                    if renamed.is_empty() {
                        "leave it unnamed"
                    } else {
                        "collide with a key already there"
                    }
                ));
            }
            if let Some(value) = fields.remove(&key) {
                fields.insert(renamed, value);
            }
        }
    }
    Ok(())
}

fn quoted_key(text: &str) -> Option<&str> {
    text.trim()
        .strip_suffix(':')?
        .trim_end()
        .strip_prefix('"')?
        .strip_suffix('"')
        .filter(|key| !key.is_empty() && !key.contains('"'))
}

fn apply_patch(
    fields: &mut Map<String, Value>,
    mut items: Option<&mut Vec<(usize, Value)>>,
    key: &str,
    edit: &RunPatch,
) -> Result<(), String> {
    let replacement = TextReplacement {
        old: &edit.old_string,
        new: &edit.new_string,
        replace_all: edit.replace_all.unwrap_or(false),
    };
    let old_key = quoted_key(&edit.old_string).unwrap_or(&edit.old_string);
    let new_key = quoted_key(&edit.new_string).unwrap_or(&edit.new_string);
    if let Some(item) = edit.item {
        let present = items
            .as_ref()
            .is_some_and(|items| items.iter().any(|(index, _)| *index == item));
        if !present {
            return Err(format!(
                "`item` {item} names no item being sent; items keep the recorded call's numbers, from 0."
            ));
        }
    }
    let mut visit = |edit_text: &mut Edit<'_>| -> Result<(), String> {
        if edit.item.is_none() {
            walk_fields(fields, "", edit_text)?;
        }
        for (index, item) in items.iter_mut().flat_map(|items| items.iter_mut()) {
            if edit.item.is_none_or(|wanted| wanted == *index) {
                walk(item, &format!("{key}[{index}]"), edit_text)?;
            }
        }
        Ok(())
    };
    let hit = |place: Place, text: &str| match place {
        Place::Key => text == old_key,
        Place::Text => replacement.occurs_in(text),
    };
    let mut found = Vec::new();
    let mut longest = String::new();
    visit(&mut |place, label, text| {
        if hit(place, text) {
            found.push(match place {
                Place::Key => format!("the key `{label}`"),
                Place::Text => format!("`{label}`"),
            });
        }
        if place == Place::Text && text.len() > longest.len() {
            longest = text.to_string();
        }
        None
    })?;
    if found.is_empty() {
        return Err(match replacement.apply(&longest) {
            Err(why) => why,
            Ok(_) => "old_string occurs nowhere in it.".to_string(),
        });
    }
    if found.len() > 1 && !replacement.replace_all {
        return Err(format!(
            "old_string occurs in {} places: {}. Lengthen it, name the item with `item` (numbered from 0), write a key as `\"name\":`, or set `replace_all`.",
            found.len(),
            found.join(", ")
        ));
    }
    let mut failed = None;
    visit(&mut |place, label, text| {
        if !hit(place, text) {
            return None;
        }
        match place {
            Place::Key => Some(new_key.to_string()),
            Place::Text => match replacement.apply(text) {
                Ok(edited) => Some(edited),
                Err(why) => {
                    failed = Some(format!("in `{label}`: {why}"));
                    None
                }
            },
        }
    })?;
    failed.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests;
