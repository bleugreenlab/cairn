use cairn_core::internal::callback::types::{
    AskUserPayload, CallBranchMode, CallPayload, ChangeItem, McpCallbackRequest, TaskPayload,
    TaskSessionMode,
};
use cairn_core::internal::execution::delegation::{
    DelegatedCallPayload, DelegatedTaskPayload, DelegatedTaskSessionMode, SpawnCallPacketsInput,
    SpawnTaskPacketsInput, TaskSpawnOutcome,
};
use cairn_core::internal::execution::jobs::{CallBranchPolicy, CreateChildTaskInput};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::blocking::{
    BlockingApplied, BlockingGroupOutcome, BlockingKind, BlockingResult,
};
use cairn_core::internal::storage::LocalDb;
use cairn_uri::{parse_uri, CairnResource};

/// Map a task spawn onto the change indices its payloads came from, one task
/// per index in order.
fn task_spawn_group_outcome(indices: &[usize], outcome: TaskSpawnOutcome) -> BlockingGroupOutcome {
    let applied = outcome
        .spawned
        .into_iter()
        .map(|task| {
            let address = task.task_uri.clone().unwrap_or_else(|| task.job_id.clone());
            let summary = match task.launch.waiting_note() {
                Some(note) => format!("Spawned task {address}, {note}"),
                None => format!("Spawned task {address}"),
            };
            BlockingApplied {
                index: indices[task.index],
                summary,
                data: serde_json::json!({
                    "taskUri": task.task_uri,
                    "jobId": task.job_id,
                    "description": task.description,
                    "launch": task.launch,
                }),
            }
        })
        .collect();
    BlockingGroupOutcome {
        blocking: outcome.response.map(BlockingResult::from),
        applied,
        failures: outcome
            .refused
            .into_iter()
            .map(|(index, error)| (indices[index], error))
            .collect(),
    }
}

/// The provider `write` call this group's effects belong to: the identity the
/// write handler selected once for the whole delivery and keyed its replay
/// ledger by. A question's tool result and a spawned child's parent link must
/// name that same call, so the group never correlates a call of its own. When
/// the delivery settled on no identity, nothing it creates is linked to a call;
/// a transcript event that arrives later cannot give it one.
fn delivery_tool_use_id(request: &McpCallbackRequest) -> Option<&str> {
    request.run_id.as_ref()?;
    request.tool_use_id.as_deref()
}

/// Run the validated blocking group without discarding structured spawn metadata.
pub(crate) async fn run_blocking_group(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    changes: &[ChangeItem],
    indices: &[usize],
    kind: BlockingKind,
) -> BlockingGroupOutcome {
    match kind {
        BlockingKind::Tasks => run_tasks_group(orch, request, changes, indices).await,
        BlockingKind::Calls => run_calls_group(orch, request, changes, indices).await,
        BlockingKind::Requests => {
            let index = indices[0];
            let Some(payload) = changes[index].payload.as_ref() else {
                return BlockingGroupOutcome::refuse_all(
                    indices,
                    "Request filing requires payload",
                );
            };
            use super::not_filed::{serve_without_filing, NotFiled};
            use cairn_core::operator_requests::fenced_command::read_alternative;
            match serve_without_filing(orch, request, payload).await {
                Some(NotFiled::Read(served)) => {
                    return BlockingGroupOutcome {
                        blocking: Some(BlockingResult {
                            text: read_alternative::served_reply(&served.uri, &served.content),
                            artifact_uri: None,
                            answers: None,
                        }),
                        applied: vec![BlockingApplied {
                            index,
                            summary: format!("Answered by {}; nothing was filed", served.uri),
                            data: serde_json::json!({ "servedBy": served.uri }),
                        }],
                        failures: Vec::new(),
                    };
                }
                Some(NotFiled::Ran(Ok(ran))) => {
                    return BlockingGroupOutcome {
                        blocking: Some(BlockingResult {
                            text: ran.text,
                            artifact_uri: ran.batch,
                            answers: None,
                        }),
                        applied: vec![BlockingApplied {
                            index,
                            summary: ran.summary,
                            data: ran.data,
                        }],
                        failures: Vec::new(),
                    };
                }
                Some(NotFiled::Ran(Err(error))) => {
                    return BlockingGroupOutcome::refuse_all(indices, error);
                }
                None => {}
            }
            match cairn_core::operator_requests::wait::file_and_wait(orch, request, payload).await {
                Ok((filed, summary, outcome)) => BlockingGroupOutcome {
                    applied: vec![BlockingApplied {
                        index,
                        summary,
                        data: serde_json::to_value(&filed).unwrap_or_default(),
                    }],
                    blocking: Some(BlockingResult {
                        text: outcome,
                        artifact_uri: Some(filed.request.uri.clone()),
                        answers: None,
                    }),
                    failures: Vec::new(),
                },
                Err(error) => BlockingGroupOutcome::refuse_all(indices, error),
            }
        }
        BlockingKind::Questions => {
            let Some(mut payload) = changes[indices[0]].payload.clone() else {
                return "Question append requires payload with a questions array"
                    .to_string()
                    .into();
            };
            let mut mode = match QuestionAskMode::of(&mut payload) {
                Ok(mode) => mode,
                Err(refusal) => return refusal.into(),
            };
            let moot_when = match mode.moot_when.as_ref() {
                Some(value) => {
                    match cairn_core::internal::execution::gates::ask_conditions::question_moot_when(orch, value, &mut mode.adjustments)
                        .await
                    {
                        Ok(moot_when) => Some(moot_when),
                        Err(refusal) => return refusal.into(),
                    }
                }
                None => None,
            };
            let ask: AskUserPayload = match serde_json::from_value(payload) {
                Ok(ask) => ask,
                Err(e) => return format!("Invalid question append payload: {e}").into(),
            };
            let memo = match mode.ordinal {
                Some(ordinal) => match question_memo(orch, request, ordinal, &ask).await {
                    Ok(QuestionMemo::Replayed(uri)) => {
                        return BlockingResult {
                            text: format!(
                            "Question already asked at ordinal {ordinal}; its answer is at {uri}"
                        ),
                            artifact_uri: Some(uri),
                            answers: None,
                        }
                        .into()
                    }
                    Ok(QuestionMemo::Ask(key)) => Some(key),
                    Err(refusal) => return refusal.into(),
                },
                None => None,
            };
            let tool_use_id = delivery_tool_use_id(request);
            let outcome = cairn_core::internal::authorization::prompts::ask_questions_with(
                orch,
                request,
                ask,
                !mode.blocking,
                tool_use_id,
                cairn_core::internal::authorization::prompts::AskExtras {
                    context: mode.context.clone(),
                    moot_when,
                    source: mode.source.clone(),
                },
            )
            .await;
            if let (Some(key), Some(uri)) = (memo, outcome.uri.as_deref()) {
                if let Err(error) = cairn_core::workflow_journal::store_entry(
                    &orch.db.local,
                    &key.run_id,
                    key.ordinal,
                    &key.hash,
                    Some(uri),
                    cairn_core::workflow_journal::JournalStatus::Success,
                )
                .await
                {
                    log::warn!("failed to journal question {uri}: {error}");
                }
            }
            // The question is a thing the write created, listed with its
            // address so a transcript renders it from data, never from prose.
            // A recorded question is applied even when its asker's home has no
            // derivable address: the prompt id still names it.
            let applied = match outcome.prompt_id.clone() {
                Some(prompt_id) => vec![BlockingApplied {
                    index: indices[0],
                    summary: cairn_common::adjustment::with_summary(
                        match (outcome.uri.as_deref(), mode.source.as_deref()) {
                            (Some(uri), Some(source)) => format!(
                                "Asked question {uri}, forwarding {source}. Its answer reaches you, and {source} stays open for you to answer in your own words; if {source} is answered directly first, {uri} closes as moot and you are told."
                            ),
                            (Some(uri), None) => format!("Asked question {uri}"),
                            (None, _) => "Asked a question that has no addressable home".to_string(),
                        },
                        &mode.adjustments,
                    ),
                    data: serde_json::json!({
                        "question": outcome.uri,
                        "promptId": prompt_id,
                        "blocking": mode.blocking,
                    }),
                }],
                None => Vec::new(),
            };
            BlockingGroupOutcome {
                blocking: Some(BlockingResult::from(outcome)),
                applied,
                failures: Vec::new(),
            }
        }
    }
}

/// The context length past which an asker is quoting rather than pointing at
/// the canonical URIs. A longer one is stored and the reply says so.
const QUESTION_CONTEXT_LIMIT: usize = 2000;

/// How a questions append asks: blocking (the default) or not, the journal
/// ordinal a workflow node keys a non-blocking ask by, its context, and the
/// raw `moot_when` clauses (validated against live facts by the caller).
#[derive(Debug, Clone, PartialEq)]
struct QuestionAskMode {
    blocking: bool,
    ordinal: Option<i64>,
    context: Option<String>,
    moot_when: Option<serde_json::Value>,
    /// The child thread question a parent's question forwards, as given.
    source: Option<String>,
    /// What was read differently from how it was written.
    adjustments: Vec<cairn_common::adjustment::Adjustment>,
}

impl QuestionAskMode {
    /// Read how a questions append asks. `background` is the run verb's word
    /// for not waiting, so it is read as `blocking`'s negation, and an ordinal
    /// (which only keys a non-blocking ask) implies `blocking: false`. Both
    /// are refused only when they contradict an explicit `blocking`.
    fn of(payload: &mut serde_json::Value) -> Result<Self, String> {
        use cairn_common::adjustment::Adjustment;
        let mut adjustments = Vec::new();
        let background = payload
            .as_object_mut()
            .and_then(|fields| fields.remove("background"));
        let explicit = match payload.get("blocking") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::Bool(blocking)) => Some(*blocking),
            Some(_) => return Err("payload.blocking is true or false".to_string()),
        };
        let from_background = match background {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::Bool(background)) => Some(!background),
            Some(_) => return Err("payload.background is true or false".to_string()),
        };
        let blocking = match (explicit, from_background) {
            (Some(blocking), Some(implied)) if blocking != implied => {
                return Err(format!(
                    "payload.blocking: {blocking} and payload.background: {} say opposite things; give blocking alone",
                    !implied
                ))
            }
            (Some(blocking), _) => Some(blocking),
            (None, Some(implied)) => {
                adjustments.push(Adjustment::new(
                    "payload.background",
                    format!("`{}`", !implied),
                    format!("`blocking: {implied}`"),
                    "a questions append says whether it waits with blocking",
                ));
                Some(implied)
            }
            (None, None) => None,
        };
        let ordinal = match payload.get("ordinal") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(value.as_i64().filter(|n| *n >= 0).ok_or_else(|| {
                "payload.ordinal is a non-negative integer, the workflow's dispatch ordinal"
                    .to_string()
            })?),
        };
        let blocking = match (ordinal, blocking) {
            (Some(_), Some(true)) => {
                return Err(
                    "payload.ordinal keys a non-blocking ask, so it cannot be given with blocking: true; drop one"
                        .to_string(),
                );
            }
            (Some(_), None) => {
                adjustments.push(Adjustment::new(
                    "payload.blocking",
                    "absent",
                    "`false`",
                    "an ordinal keys only a non-blocking ask",
                ));
                false
            }
            (_, blocking) => blocking.unwrap_or(true),
        };
        if payload.get("mootWhen").is_some() {
            return Err("payload.mootWhen is spelled moot_when".to_string());
        }
        let context = match payload.get("context") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(context)) => {
                let context = context.trim();
                let length = context.chars().count();
                if length > QUESTION_CONTEXT_LIMIT {
                    adjustments.push(Adjustment::new(
                        "payload.context",
                        format!("{length} characters"),
                        "stored whole",
                        "context past 2000 characters is quoting what a canonical URI would point at; a shorter one reads faster",
                    ));
                }
                (!context.is_empty()).then(|| context.to_string())
            }
            Some(_) => return Err("payload.context is a string".to_string()),
        };
        let moot_when = match payload.get("moot_when") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(value.clone()),
        };
        let source = match payload.get("source") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(source)) if !source.trim().is_empty() => {
                Some(source.trim().to_string())
            }
            Some(_) => {
                return Err(
                    "payload.source is the URI of the child thread's question this forwards"
                        .to_string(),
                )
            }
        };
        Ok(Self {
            blocking,
            ordinal,
            context,
            moot_when,
            source,
            adjustments,
        })
    }
}

/// The journal key a workflow's non-blocking ask is recorded under.
struct QuestionJournalKey {
    run_id: String,
    ordinal: i64,
    hash: String,
}

enum QuestionMemo {
    /// The same questions were asked at this ordinal before: their URI.
    Replayed(String),
    /// Not asked yet: ask, then journal under this key.
    Ask(QuestionJournalKey),
}

/// A workflow's ordinal-keyed ask, looked up in the journal its `agent()`
/// calls share, so a replayed script gets the question it already asked
/// (answered or not) instead of a second prompt. Only a workflow node keys
/// asks by ordinal.
async fn question_memo(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    ordinal: i64,
    ask: &AskUserPayload,
) -> Result<QuestionMemo, String> {
    let run_id = request
        .run_id
        .clone()
        .ok_or("payload.ordinal needs an authenticated workflow run")?;
    let db = cairn_core::internal::execution::routing::routing_db_for_id(&orch.db, &run_id)
        .await
        .map_err(|error| error.to_string())?;
    let agent = {
        let run_id = run_id.clone();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.agent_config_id FROM jobs j JOIN runs r ON r.job_id = j.id WHERE r.id = ?1",
                        (run_id.as_str(),),
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => cairn_core::internal::storage::RowExt::opt_text(&row, 0)?,
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?
    };
    if agent.as_deref() != Some("workflow") {
        return Err(
            "payload.ordinal is a workflow's dispatch ordinal; only a workflow node keys its asks by one"
                .to_string(),
        );
    }
    let questions = serde_json::to_string(&ask.questions).map_err(|error| error.to_string())?;
    let hash = cairn_core::workflow_journal::hash_prompt(&format!("questions:{questions}"));
    if let Ok(Some(entry)) =
        cairn_core::workflow_journal::get_entry(&orch.db.local, &run_id, ordinal).await
    {
        if entry.prompt_hash == hash {
            if let Some(uri) = entry.result_json {
                return Ok(QuestionMemo::Replayed(uri));
            }
        }
    }
    Ok(QuestionMemo::Ask(QuestionJournalKey {
        run_id,
        ordinal,
        hash,
    }))
}

/// Tasks-collection URI coordinates:
/// `(project_key, number, exec_seq, node_id, task_path)`. `task_path` is `Some`
/// when the collection is a sub-agent task's own, which delegates the way its
/// node does.
type NodeTasksCoords = (String, i32, i32, String, Option<String>);

/// Extract the owning job's coordinates from a tasks-collection append target.
/// Returns `None` if the target is not a tasks collection.
fn node_tasks_coords(target: &str) -> Option<NodeTasksCoords> {
    match cairn_uri::delegate_thread_descendant(parse_uri(target)?).ok()? {
        CairnResource::NodeTasks {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => Some((project, number, exec_seq, node_id, task_name)),
        _ => None,
    }
}

/// How a batch of tasks appends routes, decided by comparing each addressed
/// node's job against the caller's own node job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskRoute {
    /// Every append targets the caller's own node: the existing delegated
    /// task-packet pipeline (batching, inline wait, durable suspend, background).
    SelfNode,
    /// Every append targets a different node: each spawns a detached child task
    /// under that node via `create_child_task`, inheriting its branch coordinate.
    CrossNode,
    /// A mix of self and cross-node targets in one call — rejected, because self
    /// may block/suspend while cross-node returns immediately (incompatible
    /// result semantics).
    Mixed,
}

/// Decide routing from the caller's job and each append's resolved target job.
/// Pure so it is unit-testable in isolation. An empty batch is `SelfNode`
/// (the existing pipeline handles the no-op).
fn classify_task_route(caller_job_id: &str, target_job_ids: &[String]) -> TaskRoute {
    let mut any_self = false;
    let mut any_cross = false;
    for target in target_job_ids {
        if target == caller_job_id {
            any_self = true;
        } else {
            any_cross = true;
        }
    }
    match (any_self, any_cross) {
        (true, true) => TaskRoute::Mixed,
        (false, true) => TaskRoute::CrossNode,
        _ => TaskRoute::SelfNode,
    }
}

/// Run a validated tasks-append group: parse every item, resolve the caller and
/// each target node, then route to the self pipeline or the cross-node
/// `create_child_task` path (or reject a mixed batch).
///
/// Anything that stops the group before a child exists is a failure of every
/// task append in it, never blocking text.
async fn run_tasks_group(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    changes: &[ChangeItem],
    indices: &[usize],
) -> BlockingGroupOutcome {
    // Parse every item's payload and target coordinates up front.
    let mut tasks: Vec<TaskPayload> = Vec::with_capacity(indices.len());
    let mut coords: Vec<NodeTasksCoords> = Vec::with_capacity(indices.len());
    for &i in indices {
        let Some(payload) = changes[i].payload.clone() else {
            return BlockingGroupOutcome::refuse_all(
                indices,
                "Task append requires payload with at least subagentType",
            );
        };
        if let Some(problem) = cairn_core::internal::callback::types::model_keys_problem(&payload) {
            return BlockingGroupOutcome::refuse_all(
                indices,
                format!("Invalid task append payload: {problem}"),
            );
        }
        let task: TaskPayload = match serde_json::from_value(payload) {
            Ok(task) => task,
            Err(e) => {
                return BlockingGroupOutcome::refuse_all(
                    indices,
                    format!("Invalid task append payload: {e}"),
                )
            }
        };
        // Belt-and-suspenders: items only reach here after `blocking_append_kind`
        // already matched `NodeTasks`, so re-parsing the same target always yields
        // `Some`. Guard anyway rather than index into a wrong assumption.
        let Some(node_coords) = node_tasks_coords(&changes[i].target) else {
            return BlockingGroupOutcome::refuse_all(
                indices,
                format!(
                    "Task append target is not a node tasks collection: {}",
                    changes[i].target
                ),
            );
        };
        tasks.push(task);
        coords.push(node_coords);
    }

    // Resolve the caller's node job and each append's addressed node job, then
    // decide routing. The write handler resolves `cairn:~/tasks` from the
    // authenticated run before blocking classification, so every item arrives as
    // an explicit tasks URI, including self-targeted ones that resolve back to
    // `caller_job_id`.
    // A team run's job/run rows live in its replica (CAIRN-2182): resolve the
    // caller's owning DB by run id so `lookup_caller_job_id` and the target-node
    // lookups read the database the rows actually live in.
    let Some(run_id) = request.run_id.as_deref() else {
        return BlockingGroupOutcome::refuse_all(
            indices,
            "Failed to resolve caller node for task spawn: authenticated agent request is missing its run ID",
        );
    };
    let routing_db =
        match cairn_core::internal::execution::routing::routing_db_for_id(&orch.db, run_id).await {
            Ok(db) => db,
            Err(e) => {
                return BlockingGroupOutcome::refuse_all(
                    indices,
                    format!("Failed to resolve caller node for task spawn: {e}"),
                )
            }
        };
    let routing = match resolve_task_routing(&routing_db, run_id, &coords).await {
        Ok(routing) => routing,
        // Surface caller-resolution / "Node '…' not found" errors rather than
        // spawning under the caller.
        Err(e) => return BlockingGroupOutcome::refuse_all(indices, e),
    };

    match routing.route {
        TaskRoute::Mixed => BlockingGroupOutcome::refuse_all(
            indices,
            "A tasks append cannot mix self-targeted and cross-node targets in one call",
        ),
        TaskRoute::SelfNode => run_self_task_spawn(orch, request, &tasks, indices).await,
        TaskRoute::CrossNode => run_cross_node_task_spawn(orch, &tasks, &routing.target_job_ids)
            .await
            .into(),
    }
}

/// Run a validated calls-append group (CAIRN-2481). Calls are always self-spawned
/// under the caller (never cross-node), so this parses each item, enforces a
/// shared background disposition, and hands the batch to `spawn_call_packets` —
/// the caller is resolved from its authenticated run ID, not the addressed node or process cwd.
async fn run_calls_group(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    changes: &[ChangeItem],
    indices: &[usize],
) -> BlockingGroupOutcome {
    let mut calls: Vec<DelegatedCallPayload> = Vec::with_capacity(indices.len());
    let mut background: Option<bool> = None;
    for &i in indices {
        let Some(payload) = changes[i].payload.clone() else {
            return "Call append requires payload with at least a prompt"
                .to_string()
                .into();
        };
        if let Some(problem) = cairn_core::internal::callback::types::model_keys_problem(&payload) {
            return format!("Invalid call append payload: {problem}").into();
        }
        let call: CallPayload = match serde_json::from_value(payload) {
            Ok(call) => call,
            Err(e) => return format!("Invalid call append payload: {e}").into(),
        };
        let call_bg = call.run_in_background.unwrap_or(false);
        match background {
            Some(prev) if prev != call_bg => {
                return "All call appends in a single change call must share the same background value".to_string().into();
            }
            _ => background = Some(call_bg),
        }
        calls.push(delegated_call_payload(call));
    }

    let parent_tool_use_id = delivery_tool_use_id(request);
    let response = cairn_core::internal::execution::delegation::spawn_call_packets(
        orch,
        SpawnCallPacketsInput {
            run_id: request.run_id.as_deref(),
            model_facing: request.is_model_facing(),
            payloads: &calls,
            parent_tool_use_id,
            background: background.unwrap_or(false),
        },
    )
    .await;
    response.into()
}

/// Convert a wire `CallPayload` into the resolved `DelegatedCallPayload`,
/// applying the `Explore` default worker and deriving a display title from the
/// description, label, or a prompt prefix.
fn delegated_call_payload(call: CallPayload) -> DelegatedCallPayload {
    let branch_policy = match call.branch.unwrap_or_default() {
        CallBranchMode::Inherit => CallBranchPolicy::Inherit,
        CallBranchMode::None => CallBranchPolicy::None,
    };
    let description = call
        .description
        .filter(|d| !d.is_empty())
        .or_else(|| call.label.clone())
        .unwrap_or_else(|| {
            let prefix: String = call.prompt.trim().chars().take(60).collect();
            if prefix.is_empty() {
                "call".to_string()
            } else {
                prefix
            }
        });
    DelegatedCallPayload {
        description,
        prompt: call.prompt,
        subagent_type: call
            .subagent_type
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Explore".to_string()),
        models: call.models,
        output_schema: call.output_schema,
        branch_policy,
        label: call.label,
        phase: call.phase,
        task_index: call.task_index,
        ordinal: call.ordinal,
    }
}

/// The resolved routing decision for a tasks-append batch: the caller's own node
/// job, the job each append addresses, and how the batch routes.
#[derive(Debug)]
struct TaskRouting {
    target_job_ids: Vec<String>,
    route: TaskRoute,
}

/// Resolve the caller's node job and each append's addressed node job from the
/// database, then classify the route. Surfaces a caller-resolution error or a
/// clear "Node '…' not found" error rather than silently falling back to the
/// caller. Separated from `run_tasks_group` so the URI→target-job resolution —
/// the core of the cross-node fix — is exercised against a real DB in tests.
async fn resolve_task_routing(
    db: &LocalDb,
    run_id: &str,
    coords: &[NodeTasksCoords],
) -> Result<TaskRouting, String> {
    let caller_job_id =
        cairn_core::internal::execution::delegation::lookup_caller_job_id(db, run_id)
            .await
            .map_err(|e| format!("Failed to resolve caller node for task spawn: {e}"))?;
    let mut target_job_ids: Vec<String> = Vec::with_capacity(coords.len());
    for (project, number, exec_seq, node_id, task_name) in coords {
        let job_id =
            cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                db,
                project,
                *number,
                *exec_seq,
                node_id,
                task_name.as_deref(),
            )
            .await?;
        target_job_ids.push(job_id);
    }
    let route = classify_task_route(&caller_job_id, &target_job_ids);
    Ok(TaskRouting {
        target_job_ids,
        route,
    })
}

/// Spawn tasks under the caller's own node via the canonical delegated
/// task-packet pipeline (batching, inline wait, durable suspend, background).
async fn run_self_task_spawn(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    tasks: &[TaskPayload],
    indices: &[usize],
) -> BlockingGroupOutcome {
    let mut payloads = Vec::with_capacity(tasks.len());
    let mut background: Option<bool> = None;
    for task in tasks {
        let task_bg = task.run_in_background.unwrap_or(false);
        match background {
            Some(prev) if prev != task_bg => {
                return BlockingGroupOutcome::refuse_all(
                    indices,
                    "All task appends in a single change call must share the same background value",
                );
            }
            _ => background = Some(task_bg),
        }
        payloads.push(delegated_task_payload(task.clone()));
    }
    // The id the frontend links child jobs by, so the live task windows
    // resolve under the call that spawned them.
    let parent_tool_use_id = delivery_tool_use_id(request);
    let outcome = cairn_core::internal::execution::delegation::spawn_task_packets(
        orch,
        SpawnTaskPacketsInput {
            run_id: request.run_id.as_deref(),
            model_facing: request.is_model_facing(),
            cwd: &request.cwd,
            payloads: &payloads,
            parent_tool_use_id,
            background: background.unwrap_or(false),
        },
    )
    .await;
    task_spawn_group_outcome(indices, outcome)
}

/// Spawn each task as a detached child under its addressed node via
/// `create_child_task`, inheriting that node's branch coordinate (the rescue/injection
/// path). Cross-node spawns never suspend the caller, so they return
/// immediately regardless of any `background` flag.
/// Cross-node (rescue) task jobs are bare child jobs with no recipe node, so the
/// artifact-write handler has no per-task schema to resolve and validates their
/// return against the fixed `return` contract. Rather than silently drop a
/// caller's `outputSchema` (or worse, tell the child to produce a shape whose
/// write is then rejected against `return`), reject the append with a clear
/// error. Per-task output schemas are honored only on the self route, which
/// materializes the task as a recipe node carrying the schema.
fn reject_cross_node_output_schema(tasks: &[TaskPayload]) -> Option<String> {
    tasks.iter().find(|t| t.output_schema.is_some()).map(|t| {
        format!(
            "outputSchema is not supported on cross-node task appends: the target node's rescue worker returns freeform output. Omit outputSchema, or spawn under your own node (cairn:~/tasks), where a per-task schema is enforced. (task: '{}')",
            t.description
        )
    })
}

async fn run_cross_node_task_spawn(
    orch: &Orchestrator,
    tasks: &[TaskPayload],
    target_job_ids: &[String],
) -> String {
    // Reject up front so a caller who attached a schema learns their contract
    // cannot be honored here, instead of receiving a silent freeform result.
    if let Some(err) = reject_cross_node_output_schema(tasks) {
        return err;
    }

    let mut lines = Vec::with_capacity(tasks.len());
    let mut ignored_fork = false;
    for (idx, task) in tasks.iter().enumerate() {
        let target_job_id = &target_job_ids[idx];
        // Cross-node always starts a fresh session; forking another node's
        // session is not meaningful for a rescue.
        if matches!(task.session, Some(TaskSessionMode::Fork)) {
            ignored_fork = true;
        }
        let input = CreateChildTaskInput {
            parent_job_id: target_job_id.clone(),
            description: task.description.clone(),
            prompt: task.prompt.clone(),
            subagent_type: task.subagent_type.clone(),
            models: task.models.clone(),
        };
        match cairn_core::internal::execution::jobs::create_child_task(orch, input) {
            Ok(result) => {
                let uri =
                    cairn_core::jobs::queries::home_uri_for_job(&orch.db.local, &result.job_id)
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| result.job_id.clone());
                lines.push(format!("- {} ({})", uri, task.description));
            }
            // Surface clear errors (e.g. target node has no branch coordinate) rather than
            // silently spawning under the caller.
            Err(e) => {
                return format!(
                    "Failed to spawn cross-node task '{}': {e}",
                    task.description
                )
            }
        }
    }
    let mut result = format!(
        "Spawned {} cross-node task(s) under the addressed node(s); each works on that node's branch and is detached (the caller is not suspended). Results will appear at:\n{}",
        tasks.len(),
        lines.join("\n")
    );
    if ignored_fork {
        result.push_str(
            "\n\nNote: `session: fork` was ignored — cross-node tasks always start a fresh session.",
        );
    }
    result
}

fn delegated_task_payload(task: TaskPayload) -> DelegatedTaskPayload {
    let session = match task.session.unwrap_or(TaskSessionMode::New) {
        TaskSessionMode::New => DelegatedTaskSessionMode::New,
        TaskSessionMode::Fork => DelegatedTaskSessionMode::Fork,
    };
    DelegatedTaskPayload {
        description: task.description,
        prompt: task.prompt,
        subagent_type: task.subagent_type,
        models: task.models,
        session,
        task_index: task.task_index,
        output_schema: task.output_schema,
    }
}

#[cfg(test)]
mod non_blocking_question_tests {
    use super::*;
    use cairn_core::internal::db::DbState;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core::internal::services::testing::TestServicesBuilder;
    use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
    use std::sync::Arc;

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("ask.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::test_support::test_surface_ports(),
        )
        .build();
        (orch, local)
    }

    /// A workflow node (`flow`, run `wf-run`) and an ordinary agent node
    /// (`agent`, run `ag-run`) on issue 7.
    async fn seed(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-wf','e','i','p','running','flow','Flow','workflow',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-ag','e','i','p','running','agent','Agent','build',1,1)",
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-wf',1,1)",
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('wf-run','j-wf','i','live',1,1)",
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('ag-run','j-ag','i','live',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn ask(
        orch: &Orchestrator,
        run: &str,
        node: &str,
        payload: serde_json::Value,
    ) -> serde_json::Value {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/p".to_string(),
            run_id: Some(run.to_string()),
            tool: "write".to_string(),
            tool_use_id: None,
            payload: serde_json::json!({
                "changes": [{
                    "target": format!("cairn://p/prj/7/1/{node}/questions"),
                    "mode": "append",
                    "payload": payload,
                }]
            }),
            origin: None,
            callback_id: None,
        };
        let result = cairn_mcp::handlers::write::handle_write(orch, &request).await;
        serde_json::from_str(&result).unwrap()
    }

    fn questions() -> serde_json::Value {
        serde_json::json!([{
            "question": "Quantization?",
            "header": "Quant",
            "options": [
                {"label": "q8_0", "description": "fits", "recommended": true},
                {"label": "bf16", "description": "does not fit"}
            ]
        }])
    }

    async fn prompt_count(db: &LocalDb) -> i64 {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query("SELECT COUNT(*) FROM prompts", ()).await?;
                Ok(rows
                    .next()
                    .await?
                    .map(|r| r.i64(0))
                    .transpose()?
                    .unwrap_or(0))
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_workflow_asks_once_per_ordinal_and_waits_on_the_answer() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        let payload =
            serde_json::json!({"questions": questions(), "blocking": false, "ordinal": 3});
        let first = ask(&orch, "wf-run", "flow", payload.clone()).await;
        let uri = first["blocking"]["artifact_uri"]
            .as_str()
            .expect("the question's URI")
            .to_string();
        assert_eq!(uri, "cairn://p/prj/7/1/flow/questions/q-1");
        assert_eq!(prompt_count(&db).await, 1);

        let replayed = ask(&orch, "wf-run", "flow", payload).await;
        assert_eq!(
            replayed["blocking"]["artifact_uri"].as_str(),
            Some(uri.as_str())
        );
        assert_eq!(
            prompt_count(&db).await,
            1,
            "a replay asks no second question"
        );

        cairn_core::internal::authorization::prompts::answer_node_question(
            &orch,
            "prj",
            7,
            1,
            "flow",
            "q-1",
            &serde_json::json!({"answers": [{"index": 0, "selection": "q8_0"}]}),
        )
        .await
        .unwrap();
        let waited: serde_json::Value = serde_json::from_str(
            &crate::node::wait_for_question(&orch, &db, "prj", 7, 1, "flow", None, "q-1", None)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(waited["state"], "answered");
        assert_eq!(waited["answers"][0]["answer"], "q8_0");

        // A changed question at a new ordinal is a new prompt; withdrawn, the
        // wait says so rather than waiting on.
        let second = ask(
            &orch,
            "wf-run",
            "flow",
            serde_json::json!({"questions": questions(), "blocking": false, "ordinal": 4}),
        )
        .await;
        assert_eq!(
            second["blocking"]["artifact_uri"].as_str(),
            Some("cairn://p/prj/7/1/flow/questions/q-2"),
            "the same form at another ordinal is a second question"
        );
        // The memo is keyed by ordinal: a replay of each ask returns its own
        // question, never the other's.
        for (ordinal, own) in [(3, "q-1"), (4, "q-2")] {
            let replay = ask(
                &orch,
                "wf-run",
                "flow",
                serde_json::json!({"questions": questions(), "blocking": false, "ordinal": ordinal}),
            )
            .await;
            assert_eq!(
                replay["blocking"]["artifact_uri"].as_str(),
                Some(format!("cairn://p/prj/7/1/flow/questions/{own}").as_str())
            );
        }
        assert_eq!(prompt_count(&db).await, 2);
        // A different form at an asked ordinal is a divergence: it is asked
        // afresh, never answered from the memo.
        let diverged = ask(
            &orch,
            "wf-run",
            "flow",
            serde_json::json!({"questions": [{"question": "Something else?", "header": null, "options": []}], "blocking": false, "ordinal": 3}),
        )
        .await;
        assert_eq!(
            diverged["blocking"]["artifact_uri"].as_str(),
            Some("cairn://p/prj/7/1/flow/questions/q-3")
        );
        db.execute(
            "UPDATE prompts SET withdrawn_at = 9, withdrawn_cause = 'operator_stop' WHERE uri_segment = 'q-2'",
            (),
        )
        .await
        .unwrap();
        let waited: serde_json::Value = serde_json::from_str(
            &crate::node::wait_for_question(&orch, &db, "prj", 7, 1, "flow", None, "q-2", None)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            waited,
            serde_json::json!({"state": "withdrawn", "cause": "operator_stop"})
        );
    }

    /// A sub-agent task asks through the real write path, at its explicit home
    /// and at `cairn:~/questions`: each reply names the question nested under
    /// the parent node, lists it as applied, and that exact URI reads it back.
    /// The flat `.../{task}/questions/...` form names no node and resolves to
    /// nothing.
    #[tokio::test]
    async fn a_task_asks_and_reads_its_question_back_at_the_nested_uri_it_was_given() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        for sql in [
            "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-tk','e','j-ag','i','p','running','review','Review','explore',1,1)",
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('tk-run','j-tk','i','live',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        let home = "cairn://p/prj/7/1/agent/task/review";
        let read = |uri: String| {
            let orch = orch.clone();
            async move {
                let request = McpCallbackRequest {
                    answer_bound_ms: None,
                    thread_id: None,
                    cwd: "/tmp/p".to_string(),
                    run_id: Some("tk-run".to_string()),
                    tool: "read_issue_resource".to_string(),
                    tool_use_id: None,
                    payload: serde_json::json!({ "uri": uri }),
                    origin: None,
                    callback_id: None,
                };
                cairn_mcp::handlers::issue_resources::handle_read_issue_resource(&orch, &request)
                    .await
            }
        };

        for (target, segment) in [
            (format!("{home}/questions"), "q-1"),
            ("cairn:~/questions".to_string(), "q-2"),
        ] {
            let report = write_at(
                &orch,
                "tk-run",
                &target,
                "append",
                serde_json::json!({
                    "question": format!("Which plan for {segment}?"),
                    "options": ["Plan A", "Plan B"],
                    "blocking": false,
                }),
            )
            .await;
            let nested = format!("{home}/questions/{segment}");
            assert_eq!(
                report["blocking"]["artifact_uri"].as_str(),
                Some(nested.as_str()),
                "{target}: {report}"
            );
            assert_eq!(
                report["applied"][0]["data"]["question"].as_str(),
                Some(nested.as_str()),
                "{target}: the recorded question is applied: {report}"
            );
            assert_eq!(
                report["failures"].as_array().map(Vec::len).unwrap_or(0),
                0,
                "{report}"
            );

            let back = read(nested.clone()).await;
            assert!(
                back.contains(&format!("Which plan for {segment}?")),
                "{nested}: {back}"
            );
            let flat = read(format!("cairn://p/prj/7/1/review/questions/{segment}")).await;
            assert!(
                !flat.contains(&format!("Which plan for {segment}?")),
                "the flat form resolves to nothing: {flat}"
            );
        }
    }

    /// A thread `platform` (session job `j-th`, run `th-run` on an open turn)
    /// and issues the conditions name: 8 merged, 9 closed, 10 still active.
    async fn seed_thread(db: &LocalDb) {
        for sql in [
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i8','p',8,'Merged','merged',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i9','p',9,'Closed','closed',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i10','p',10,'Open','active',1,1)",
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at) VALUES ('t','p','platform','active',1,1)",
            "INSERT INTO executions (id, recipe_id, project_id, status, started_at, seq) VALUES ('e-t','thread','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, thread_id, project_id, status, uri_segment, node_name, agent_config_id, current_session_id, created_at, updated_at) VALUES ('j-th','e-t','t','p','running','thread','thread','thread','s-th',1,1)",
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s-th','j-th',1,1)",
            "INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at) VALUES ('th-run','j-th','s-th','live',1,1)",
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('th-turn','s-th','th-run','j-th',1,'running','initial',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn write_at(
        orch: &Orchestrator,
        run: &str,
        target: &str,
        mode: &str,
        payload: serde_json::Value,
    ) -> serde_json::Value {
        write_as(orch, run, None, target, mode, payload).await
    }

    /// The `write` input a single-item delivery carries.
    fn one_change(target: &str, mode: &str, payload: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "changes": [{ "target": target, "mode": mode, "payload": payload }]
        })
    }

    /// [`write_at`] as a delivery that carries the provider id `carried`.
    async fn write_as(
        orch: &Orchestrator,
        run: &str,
        carried: Option<&str>,
        target: &str,
        mode: &str,
        payload: serde_json::Value,
    ) -> serde_json::Value {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/p".to_string(),
            run_id: Some(run.to_string()),
            tool: "write".to_string(),
            tool_use_id: carried.map(str::to_string),
            payload: one_change(target, mode, payload),
            origin: None,
            callback_id: None,
        };
        let result = cairn_mcp::handlers::write::handle_write(orch, &request).await;
        serde_json::from_str(&result).unwrap()
    }

    const THREAD_QUESTIONS: &str = "cairn://p/prj/platform/questions";

    /// Ask on the thread and pin the prompt to the thread's open turn, as the
    /// live process state would.
    async fn thread_ask(
        orch: &Orchestrator,
        db: &LocalDb,
        payload: serde_json::Value,
    ) -> serde_json::Value {
        let report = write_at(orch, "th-run", THREAD_QUESTIONS, "append", payload).await;
        db.execute(
            "UPDATE prompts SET turn_id = 'th-turn' WHERE job_id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        report
    }

    async fn text(db: &LocalDb, sql: &str) -> Option<String> {
        db.query_opt_text(sql, ()).await.unwrap()
    }

    fn thread_question(
        context: Option<&str>,
        moot_when: Option<serde_json::Value>,
    ) -> serde_json::Value {
        let mut payload = serde_json::json!({
            "questions": [{"question": "Merge #10 now?\nIt is green.", "options": []}],
            "blocking": false,
        });
        if let Some(context) = context {
            payload["context"] = serde_json::json!(context);
        }
        if let Some(moot_when) = moot_when {
            payload["moot_when"] = moot_when;
        }
        payload
    }

    fn merged(number: i32) -> serde_json::Value {
        serde_json::json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
    }

    #[tokio::test]
    async fn a_thread_asks_without_blocking_and_gets_its_own_question_uri_with_context() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let report = thread_ask(
            &orch,
            &db,
            thread_question(Some("  About cairn://p/prj/10, green since noon. "), None),
        )
        .await;
        let uri = "cairn://p/prj/platform/questions/q-1";
        assert_eq!(
            report["blocking"]["artifact_uri"].as_str(),
            Some(uri),
            "{report}"
        );
        assert!(
            report
                .to_string()
                .contains(&format!("\"question\":\"{uri}\"")),
            "the report carries the question's URI as data: {report}"
        );
        assert_eq!(
            text(&db, "SELECT context FROM prompts WHERE job_id = 'j-th'")
                .await
                .as_deref(),
            Some("About cairn://p/prj/10, green since noon.")
        );
        let long = "x".repeat(2001);
        let stored = thread_ask(&orch, &db, thread_question(Some(&long), None)).await;
        assert!(
            stored
                .to_string()
                .contains("Adjusted: `payload.context` 2001 characters"),
            "a long context is stored and reported, not refused: {stored}"
        );

        let single = crate::node::read_question(&db, "prj", 0, 0, "platform", None, "q-1")
            .await
            .unwrap();
        for expected in [
            "Status: open · non-blocking",
            "URI: cairn://p/prj/platform/questions/q-1",
            "## Context\n\nAbout cairn://p/prj/10",
            "(awaiting answer)",
        ] {
            assert!(
                single.contains(expected),
                "missing {expected:?} in {single}"
            );
        }
    }

    #[tokio::test]
    async fn flat_and_nested_questions_store_the_same_form_and_report_adjustments() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let flat = serde_json::json!({
            "blocking": false, "question": "Merge now?",
            "context": "About cairn://p/prj/10",
            "moot_when": [{"fact": "issue_merged", "issue": "cairn://p/prj/10"}],
            "options": ["Accept and merge", "Do not merge: explain"],
            "header": "Merge", "multiSelect": false
        });
        let report = thread_ask(&orch, &db, flat).await;
        let rendered = report.to_string();
        assert!(rendered.contains("Adjusted:"), "{report}");
        assert!(rendered.contains("flat single question"), "{report}");
        assert_eq!(
            rendered.matches("bare-string options").count(),
            1,
            "{report}"
        );
        assert!(rendered.contains("payload.moot_when[0].fact"), "{report}");
        assert_eq!(rendered.matches("Adjusted:").count(), 3, "{report}");
        assert_eq!(prompt_count(&db).await, 1, "{report}");
        let nested = serde_json::json!({
            "blocking": false, "context": "About cairn://p/prj/10",
            "moot_when": merged(10),
            "questions": [{
                "question": "Merge now?", "header": "Merge", "multiSelect": false,
                "options": [
                    {"label": "Accept and merge", "description": ""},
                    {"label": "Do not merge: explain", "description": ""}
                ]
            }]
        });
        thread_ask(&orch, &db, nested.clone()).await;
        let mut strings = nested;
        strings["questions"][0]["options"] =
            serde_json::json!(["Accept and merge", {"label": "Do not merge: explain"}]);
        let report = thread_ask(&orch, &db, strings).await;
        assert!(
            report.to_string().contains("bare-string options"),
            "{report}"
        );
        let stored = db
            .query_all(
                "SELECT questions FROM prompts WHERE job_id = 'j-th' ORDER BY uri_segment",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(stored.len(), 3);
        assert_eq!(stored[0], stored[1]);
        assert_eq!(stored[1], stored[2]);
    }

    #[tokio::test]
    async fn ambiguous_or_malformed_question_shapes_refuse_without_storing() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        for (payload, expected) in [
            (
                serde_json::json!({"question": "Which?", "questions": []}),
                vec!["question", "questions", "ambiguous"],
            ),
            (
                serde_json::json!({"options": ["Yes"]}),
                vec!["options", "requires a top-level question"],
            ),
            (
                serde_json::json!({"question": "Which?", "options": [42, {}]}),
                vec!["options[0]", "options[1]", "string label"],
            ),
            (
                serde_json::json!({"questions": [{"question": "Which?", "options": [false]}]}),
                vec!["options[0]", "string label"],
            ),
            (
                serde_json::json!({"questions": [], "nonsense": 1, "unrecognized": 2}),
                vec!["nonsense", "unrecognized", "Unknown payload key(s)"],
            ),
        ] {
            let mut payload = payload;
            payload["blocking"] = serde_json::json!(false);
            let report = thread_ask(&orch, &db, payload).await;
            for expected in expected {
                assert!(
                    report.to_string().contains(expected),
                    "{expected}: {report}"
                );
            }
        }
        assert_eq!(prompt_count(&db).await, 0);
    }

    #[tokio::test]
    async fn moot_when_refuses_what_could_never_close_the_question() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        for (moot_when, expected) in [
            (serde_json::json!("when #10 merges"), "payload.moot_when"),
            (merged(8), "is already true"),
            (merged(9), "can never come true"),
            (
                serde_json::json!([{"fact": "issue_resolutoin", "issue": "cairn://p/prj/10"}]),
                "unknown gate fact",
            ),
        ] {
            let report = thread_ask(&orch, &db, thread_question(None, Some(moot_when))).await;
            assert!(
                report.to_string().contains(expected),
                "{expected}: {report}"
            );
        }
        assert_eq!(prompt_count(&db).await, 0, "a refused ask records nothing");
        let opened = thread_ask(&orch, &db, thread_question(None, Some(merged(10)))).await;
        assert!(opened["blocking"]["artifact_uri"].is_string(), "{opened}");
        assert_eq!(
            text(
                &db,
                "SELECT effect FROM ask_conditions WHERE ask_kind = 'question'"
            )
            .await
            .as_deref(),
            Some("moot")
        );
    }

    #[tokio::test]
    async fn handled_moot_and_withdraw_close_a_question_once_and_name_it_to_the_asker() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, None)).await;
        let q1 = format!("{THREAD_QUESTIONS}/q-1");

        write_at(
            &orch,
            "ag-run",
            &q1,
            "patch",
            serde_json::json!({"answer": "yes", "handled": true}),
        )
        .await;

        write_at(
            &orch,
            "ag-run",
            &q1,
            "patch",
            serde_json::json!({"handled": true, "note": "merged it from the console"}),
        )
        .await;
        assert_eq!(
            text(
                &db,
                "SELECT response FROM prompts WHERE uri_segment = 'q-1' AND job_id = 'j-th'"
            )
            .await
            .as_deref(),
            Some(r#"{"form":"handled","note":"merged it from the console"}"#)
        );
        text(
            &db,
            "SELECT content FROM queued_messages WHERE job_id = 'j-th'",
        )
        .await
        .expect("the asker is told at its next tool boundary");

        write_at(
            &orch,
            "ag-run",
            &q1,
            "patch",
            serde_json::json!({"moot": true}),
        )
        .await;
        let waited: serde_json::Value = serde_json::from_str(
            &crate::node::wait_for_question(&orch, &db, "prj", 0, 0, "platform", None, "q-1", None)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(waited["state"], "handled");
        assert_eq!(waited["note"], "merged it from the console");
    }

    #[tokio::test]
    async fn a_question_moots_itself_when_its_issue_merges_and_the_asker_is_told_once() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, Some(merged(10)))).await;
        let now = chrono::Utc::now().timestamp();
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, now)
            .await
            .unwrap();
        assert_eq!(
            text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'").await,
            None,
            "nothing before the merge"
        );

        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, now)
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, now)
            .await
            .unwrap();
        let stored = text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'")
            .await
            .unwrap();
        assert!(stored.contains(r#""form":"moot""#), "{stored}");
        assert_eq!(
            text(
                &db,
                "SELECT resolution_surface FROM prompts WHERE job_id = 'j-th'"
            )
            .await,
            None,
            "a condition's moot has no operator surface"
        );
        assert_eq!(
            db.query_all("SELECT id FROM queued_messages", (), |row| row.text(0))
                .await
                .unwrap()
                .len(),
            1,
            "told exactly once"
        );
        assert_eq!(
            text(&db, "SELECT fired_kind FROM ask_conditions")
                .await
                .as_deref(),
            Some("satisfied")
        );
        assert!(
            text(
                &db,
                "SELECT id FROM ask_conditions WHERE delivered_at IS NOT NULL"
            )
            .await
            .is_some(),
            "the condition owes nothing more"
        );
    }

    #[tokio::test]
    async fn an_answered_question_clears_its_condition_silently() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, Some(merged(10)))).await;
        write_at(
            &orch,
            "ag-run",
            &format!("{THREAD_QUESTIONS}/q-1"),
            "patch",
            serde_json::json!({"answer": "not yet"}),
        )
        .await;
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            &orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        assert_eq!(
            text(&db, "SELECT fired_kind FROM ask_conditions")
                .await
                .as_deref(),
            Some("cleared")
        );
        let stored = text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'")
            .await
            .unwrap();
        assert!(stored.starts_with('['), "the answer stands: {stored}");
    }

    /// A blocking ask whose `moot_when` comes true while its call waits: the
    /// call returns the moot, framed with the question's URI, and its report
    /// names the question as data.
    #[tokio::test]
    async fn a_blocking_question_moots_itself_and_the_waiting_call_returns_the_moot() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        db.execute(
            "UPDATE jobs SET current_turn_id = 'th-turn' WHERE id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        let mut payload = thread_question(None, Some(merged(10)));
        payload["blocking"] = serde_json::json!(true);
        let asking = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                write_at(&orch, "th-run", THREAD_QUESTIONS, "append", payload).await
            })
        };
        // The prompt row is on its turn, as the live process state puts it.
        for _ in 0..200 {
            if prompt_count(&db).await == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        db.execute(
            "UPDATE prompts SET turn_id = 'th-turn' WHERE job_id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            &orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        let report = tokio::time::timeout(std::time::Duration::from_secs(10), asking)
            .await
            .expect("the waiting call returns once the question moots")
            .unwrap();
        assert!(
            report
                .to_string()
                .contains("\"question\":\"cairn://p/prj/platform/questions/q-1\""),
            "a blocking ask's report names the question too: {report}"
        );
    }

    /// A blocking question is applied as soon as it exists: while its call
    /// still waits for the answer, the delivery's snapshot already says so.
    #[tokio::test]
    async fn a_blocking_question_is_applied_while_its_call_waits_for_the_answer() {
        use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, ItemState};
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        db.execute(
            "UPDATE jobs SET current_turn_id = 'th-turn' WHERE id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        let delivery = Delivery::new();
        let asking = {
            let (orch, delivery) = (orch.clone(), delivery.clone());
            let payload = blocking_thread_question();
            cairn_common::task::spawn(serve_delivery(delivery, async move {
                write_at(&orch, "th-run", THREAD_QUESTIONS, "append", payload).await
            }))
        };
        for _ in 0..500 {
            if prompt_count(&db).await == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mut applied = false;
        for _ in 0..200 {
            if delivery.snapshot().items == [ItemState::Applied] {
                applied = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(applied, "{:?}", delivery.snapshot());
        assert!(!asking.is_finished(), "the call still waits for the answer");

        db.execute(
            "UPDATE prompts SET turn_id = 'th-turn' WHERE job_id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            &orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), asking)
            .await
            .expect("the waiting call returns once the question moots")
            .unwrap();
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items, [ItemState::Applied]);
        assert!(snapshot.in_flight.is_empty());
    }

    /// A `write` the thread run makes, carrying `carried` and `callback`.
    fn thread_write(
        carried: Option<&str>,
        callback: &str,
        target: &str,
        payload: serde_json::Value,
    ) -> McpCallbackRequest {
        McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/p".to_string(),
            run_id: Some("th-run".to_string()),
            tool: "write".to_string(),
            tool_use_id: carried.map(str::to_string),
            payload: one_change(target, "append", payload),
            origin: None,
            callback_id: Some(callback.to_string()),
        }
    }

    /// Every write-outcome notice: `(source_ref, content)`.
    async fn write_outcome_notices(db: &LocalDb) -> Vec<(String, String)> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT source_ref, content FROM suppressed_wakes WHERE source_kind = 'write_outcome'",
                        (),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?));
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
    }

    /// A write parked on its question, whose transport drops once the
    /// question exists, is left to finish. Released, it settles its row,
    /// which reads settled at its callback id, and its served task reports it
    /// late in exactly one notice naming that record, however often it is
    /// finalized.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parked_write_dropped_then_released_settles_with_one_notice() {
        use cairn_core::internal::callback::delivery::{
            serve_delivery, Delivery, DropAction, ItemState,
        };
        use cairn_core::internal::callback::dispatch_types::DispatchOutput;
        use cairn_core::internal::security::{Crossing, ObservedSafe};
        use cairn_mcp::dispatch::finish_delivery;
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        db.execute(
            "UPDATE jobs SET current_turn_id = 'th-turn' WHERE id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        let request = thread_write(
            Some("toolu-parked"),
            "cb-parked",
            THREAD_QUESTIONS,
            blocking_thread_question(),
        );
        let delivery = Delivery::new();
        let asking = {
            let (orch, request) = (orch.clone(), request.clone());
            cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
                cairn_mcp::handlers::write::handle_write(&orch, &request).await
            }))
        };
        let mut applied = false;
        for _ in 0..1000 {
            if delivery.snapshot().items == [ItemState::Applied] {
                applied = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(applied, "{:?}", delivery.snapshot());
        assert!(!asking.is_finished(), "the call is parked on its question");

        // The transport gives up: the question already exists, so the write
        // is left to finish rather than cut off.
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        db.execute(
            "UPDATE prompts SET turn_id = 'th-turn' WHERE job_id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            &orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        let content = tokio::time::timeout(std::time::Duration::from_secs(10), asking)
            .await
            .expect("the released write finishes")
            .unwrap();
        let output = ObservedSafe::observe(
            DispatchOutput {
                content,
                ..Default::default()
            },
            Crossing::FinalResponse,
        );
        finish_delivery(&orch, &request, &delivery, &output).await;
        finish_delivery(&orch, &request, &delivery, &output).await;

        let notices = write_outcome_notices(&db).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        let (address, text) = &notices[0];
        assert!(
            address.starts_with("cairn://p/prj/") && address.ends_with("/writes/cb-parked"),
            "{address}"
        );
        assert!(text.contains(&format!("`{address}`")), "{text}");
        assert!(text.contains("1 applied"), "{text}");

        let reader = McpCallbackRequest {
            tool: "read".to_string(),
            ..request.clone()
        };
        for uri in [address.clone(), "cairn:~/writes/cb-parked".to_string()] {
            let record = crate::read::produce_cairn_resource(&orch, &reader, &uri).await;
            assert!(!record.failed, "{uri}: {}", record.content);
            assert!(
                record.content.contains("\n\nsettled\n"),
                "{uri}: {}",
                record.content
            );
            assert!(
                record.content.contains("questions/q-1"),
                "{uri}: {}",
                record.content
            );
        }
    }

    /// Serve `request` as `delivery` the way the transport's core task does:
    /// the handler, then the handoff that claims the answer inline or reports
    /// it late.
    fn serve_like_transport(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        delivery: &Arc<cairn_core::internal::callback::delivery::Delivery>,
    ) -> tokio::task::JoinHandle<String> {
        use cairn_core::internal::callback::delivery::serve_delivery;
        use cairn_core::internal::callback::dispatch_types::DispatchOutput;
        use cairn_core::internal::security::{Crossing, ObservedSafe};
        use cairn_mcp::dispatch::finish_delivery;
        let (orch, request, served) = (orch.clone(), request.clone(), delivery.clone());
        cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
            let content = cairn_mcp::handlers::write::handle_write(&orch, &request).await;
            let output = ObservedSafe::observe(
                DispatchOutput {
                    content: content.clone(),
                    ..Default::default()
                },
                Crossing::FinalResponse,
            );
            finish_delivery(&orch, &request, &served, &output).await;
            content
        }))
    }

    fn deadline_answer<T>(
        raced: cairn_mcp::dispatch::Raced<T>,
    ) -> cairn_mcp::dispatch::DeadlineAnswer {
        match raced {
            cairn_mcp::dispatch::Raced::AtDeadline(answer) => answer,
            cairn_mcp::dispatch::Raced::Finished(_) => {
                panic!("expected the host to answer at the deadline")
            }
        }
    }

    /// A blocking question carrying a finite bound is held to it: parked on
    /// its answer past the bound, the call is answered at the bound, applied
    /// with its confirmed record. Released, it settles the record and the
    /// work reports it in exactly one notice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parked_question_with_a_finite_bound_is_answered_at_it_then_noticed_once() {
        use cairn_core::internal::callback::delivery::{Delivery, DropAction};
        use cairn_mcp::dispatch::race_answer;
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        db.execute(
            "UPDATE jobs SET current_turn_id = 'th-turn' WHERE id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        let mut request = thread_write(
            Some("toolu-deadline"),
            "cb-deadline",
            THREAD_QUESTIONS,
            blocking_thread_question(),
        );
        request.answer_bound_ms = Some(3_000);
        let delivery = Delivery::new();
        let mut work = serve_like_transport(&orch, &request, &delivery);
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            race_answer(&request, &delivery, &mut work),
        )
        .await
        .expect("the host answers at the bound");
        let answer = deadline_answer(answer);
        assert_eq!(answer.action, DropAction::Finish);
        assert_eq!(answer.handle.as_deref(), Some("cairn:~/writes/cb-deadline"));
        let shown = cairn_common::delivery::change_result_text(&answer.output.content);
        let first = shown.text.lines().next().unwrap();
        assert!(first.contains("`cairn:~/writes/cb-deadline`"), "{first}");
        assert!(first.ends_with("So far: 1 applied."), "{first}");
        assert!(
            !work.is_finished(),
            "the question still waits for its answer"
        );

        db.execute(
            "UPDATE prompts SET turn_id = 'th-turn' WHERE job_id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            &orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), work)
            .await
            .expect("the released write finishes")
            .unwrap();

        let notices = write_outcome_notices(&db).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        let (address, text) = &notices[0];
        assert!(address.ends_with("/writes/cb-deadline"), "{address}");
        assert!(text.contains("when its answer bound passed"), "{text}");
        let reader = McpCallbackRequest {
            tool: "read".to_string(),
            ..request.clone()
        };
        let record =
            crate::read::produce_cairn_resource(&orch, &reader, "cairn:~/writes/cb-deadline").await;
        assert!(!record.failed, "{}", record.content);
        assert!(
            record.content.contains("\n\nsettled\n"),
            "{}",
            record.content
        );
    }

    /// A three-item write parked inside its second item past the bound
    /// answers applied / running / will not run; released, it finishes the
    /// second item and never runs the third, and its record and its one
    /// notice say so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_multi_item_write_at_its_deadline_runs_no_later_item() {
        use cairn_core::internal::callback::delivery::{Delivery, DropAction};
        use cairn_core::internal::callback::write_replay::{gate_resource_item, ItemPhase};
        use cairn_mcp::dispatch::race_answer;
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let todo = |content: &str| {
            serde_json::json!({"target": "cairn:~/todos", "mode": "append",
                               "payload": {"todos": [{"content": content, "status": "pending"}]}})
        };
        let mut request = thread_write(
            Some("toolu-multi"),
            "cb-multi",
            "cairn:~/todos",
            serde_json::json!({}),
        );
        request.payload =
            serde_json::json!({"changes": [todo("first"), todo("second"), todo("third")]});
        request.answer_bound_ms = Some(1_500);
        let gate = gate_resource_item("th-run", "toolu-multi", 1, ItemPhase::AfterDispatch);
        let delivery = Delivery::new();
        let mut work = serve_like_transport(&orch, &request, &delivery);
        let answer = deadline_answer(
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                race_answer(&request, &delivery, &mut work),
            )
            .await
            .expect("the host answers at the bound"),
        );
        assert_eq!(answer.action, DropAction::Finish);
        assert_eq!(answer.handle.as_deref(), Some("cairn:~/writes/cb-multi"));
        let report: serde_json::Value = serde_json::from_str(&answer.output.content).unwrap();
        assert_eq!(
            report["applied"].as_array().map(Vec::len),
            Some(1),
            "{report}"
        );
        assert_eq!(report["unsettled"][0]["index"], 1, "{report}");
        assert_eq!(report["unsettled"][0]["state"], "running", "{report}");
        assert_eq!(report["unsettled"][1]["index"], 2, "{report}");
        assert_eq!(report["unsettled"][1]["state"], "not_started", "{report}");

        gate.release();
        let content = tokio::time::timeout(std::time::Duration::from_secs(10), work)
            .await
            .expect("the write finishes its current item")
            .unwrap();
        assert_eq!(todo_count(&db).await, "2", "{content}");
        let notices = write_outcome_notices(&db).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(
            notices[0].1.contains("2 applied, 1 not started"),
            "{}",
            notices[0].1
        );
    }

    /// The deadline fires while the database writer is held and the write is
    /// still claiming: the answer arrives from memory on time, nothing of the
    /// write ever runs, and a claim that completes once the writer frees
    /// cannot restart it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deadline_while_the_writer_is_held_answers_from_memory_and_runs_nothing() {
        use cairn_core::internal::callback::delivery::Delivery;
        use cairn_mcp::dispatch::race_answer;
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let mut request = thread_write(
            Some("toolu-held"),
            "cb-held",
            "cairn:~/todos",
            serde_json::json!({"todos": [{"content": "held", "status": "pending"}]}),
        );
        request.answer_bound_ms = Some(500);
        let (held, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let holder = {
            let (db, held, release) = (db.clone(), held.clone(), release.clone());
            cairn_common::task::spawn(async move {
                db.exclusive(|_| {
                    let (held, release) = (held.clone(), release.clone());
                    Box::pin(async move {
                        held.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                })
                .await
                .unwrap();
            })
        };
        held.notified().await;
        let delivery = Delivery::new();
        let mut work = serve_like_transport(&orch, &request, &delivery);
        let started = std::time::Instant::now();
        let answer = deadline_answer(
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                race_answer(&request, &delivery, &mut work),
            )
            .await
            .expect("the memory answer does not wait for the writer"),
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        let report: serde_json::Value = serde_json::from_str(&answer.output.content).unwrap();
        assert_eq!(report["applied"], serde_json::json!([]), "{report}");
        assert_eq!(report["unsettled"][0]["state"], "not_started", "{report}");

        release.notify_one();
        holder.await.unwrap();
        // Whether the work was cancelled (still preparing) or stopped at its
        // first item (its claim had begun), it ends without an effect.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), work).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(todo_count(&db).await, "0");
    }

    /// A correlated retransmission colliding with a row its first delivery
    /// still holds waits no longer than what is left of its own bound, names
    /// the record, and applies nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_correlated_retransmission_is_answered_inside_its_bound_and_applies_nothing() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let mut request = thread_write(
            Some("toolu-stuck"),
            "cb-stuck-c",
            "cairn:~/todos",
            serde_json::json!({"todos": [{"content": "stuck", "status": "pending"}]}),
        );
        // The same input digest, under the correlated key.
        let mut fallback_shaped = request.clone();
        fallback_shaped.tool_use_id = None;
        let (_, digest) = fallback_key(&orch, &fallback_shaped).await;
        seed_fallback_row(
            &db,
            ("toolu-stuck".to_string(), digest),
            &request,
            chrono::Utc::now().timestamp_millis(),
        )
        .await;
        request.answer_bound_ms = Some(400);

        let started = std::time::Instant::now();
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cairn_mcp::handlers::write::handle_write(&orch, &request),
        )
        .await
        .expect("the retransmission answers inside its bound, not after 30 s");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert!(answer.contains("did not settle within"), "{answer}");
        assert_eq!(todo_count(&db).await, "0", "{answer}");
    }

    /// A run-owned resource write with only a callback id, whose fallback
    /// claim cannot be written within what is left of its answer bound, is
    /// not gated by it: it applies, and its delivery confirms no record.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_whose_fallback_claim_expires_still_applies_unrecorded() {
        use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, ItemState};
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let mut request = thread_write(
            None,
            "cb-proceeds",
            "cairn:~/todos",
            serde_json::json!({"todos": [{"content": "proceeds", "status": "pending"}]}),
        );
        request.answer_bound_ms = Some(0);

        // Hold the database's exclusive writer slot, so the claim's insert
        // waits past its (zero) bound.
        let (held, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let holder = {
            let (db, held, release) = (db.clone(), held.clone(), release.clone());
            tokio::spawn(async move {
                db.exclusive(|_| {
                    let (held, release) = (held.clone(), release.clone());
                    Box::pin(async move {
                        held.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                })
                .await
                .unwrap();
            })
        };
        held.notified().await;
        let delivery = Delivery::new();
        let write = {
            let (orch, request) = (orch.clone(), request.clone());
            cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
                cairn_mcp::handlers::write::handle_write(&orch, &request).await
            }))
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        release.notify_one();
        holder.await.unwrap();
        let answer = tokio::time::timeout(std::time::Duration::from_secs(30), write)
            .await
            .expect("the write finishes once the writer is free")
            .unwrap();

        let report: serde_json::Value = serde_json::Deserializer::from_str(&answer)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            report["applied"].as_array().map(Vec::len),
            Some(1),
            "{answer}"
        );
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items, [ItemState::Applied]);
        // A row the dropped insert may have left is settled by the write with
        // its own report, never left pending, and only then named as a record.
        let late = text(
            &db,
            "SELECT report FROM write_replay_ledger WHERE tool_use_id = 'cb:cb-proceeds'",
        )
        .await;
        assert!(
            late.as_deref().is_none_or(|row| {
                !cairn_core::internal::callback::write_replay::is_pending(row)
            }),
            "{late:?}"
        );
        assert_eq!(
            snapshot.recorded_key.as_deref(),
            late.as_ref().map(|_| "cb:cb-proceeds"),
            "{answer}"
        );
    }

    /// The `cb:` key and digest a turn-less thread write claims under.
    async fn fallback_key(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
    ) -> (String, Option<String>) {
        cairn_core::internal::callback::write_replay::fallback_key_for_test(orch, request)
            .await
            .expect("a turn-less thread write takes the fallback key")
    }

    /// Seed the thread run's fallback row `(key, digest)` for `request`, still
    /// pending as its claim would have left it, stamped at `created_at`.
    async fn seed_fallback_row(
        db: &LocalDb,
        (key, digest): (String, Option<String>),
        request: &McpCallbackRequest,
        created_at: i64,
    ) -> String {
        db.execute(
                "INSERT INTO write_replay_ledger (run_id, tool_use_id, report, created_at, input_digest, callback_id)
                 VALUES ('th-run', ?1, ?2, ?3, ?4, ?5)",
                cairn_db::turso::params![
                    key.clone(),
                    cairn_core::internal::callback::write_replay::RESOURCE_PENDING,
                    created_at,
                    digest,
                    request.callback_id.clone()
                ],
            )
            .await
            .unwrap();
        key
    }

    async fn todo_count(db: &LocalDb) -> String {
        text(db, "SELECT CAST(COUNT(*) AS TEXT) FROM todos")
            .await
            .unwrap_or_default()
    }

    /// A retransmission colliding with a row the first delivery holds pending
    /// is answered inside its own short answer bound, names the record, and
    /// applies nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fallback_retransmission_is_answered_inside_its_bound_and_applies_nothing() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let mut request = thread_write(
            None,
            "cb-stuck",
            "cairn:~/todos",
            serde_json::json!({"todos": [{"content": "stuck", "status": "pending"}]}),
        );
        let key = fallback_key(&orch, &request).await;
        seed_fallback_row(&db, key, &request, chrono::Utc::now().timestamp_millis()).await;
        request.answer_bound_ms = Some(400);

        let started = std::time::Instant::now();
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cairn_mcp::handlers::write::handle_write(&orch, &request),
        )
        .await
        .expect("the retransmission answers inside its bound, not after 30 s");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert!(answer.contains("did not settle within"), "{answer}");
        assert!(answer.contains("`cairn:~/writes/cb-stuck`"), "{answer}");
        assert_eq!(todo_count(&db).await, "0", "{answer}");
    }

    /// The late-commit case end to end: the fallback claim's bound expires,
    /// the write applies unrecorded, and the row its dropped insert left lands
    /// only afterwards. The write settles that row with its own report, so
    /// the record reads true, and a retransmission replays it at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_its_expired_claim_left_late_is_settled_by_the_write() {
        use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, ItemState};
        use cairn_core::internal::callback::write_replay as replay;
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let mut request = thread_write(
            None,
            "cb-late",
            "cairn:~/todos",
            serde_json::json!({"todos": [{"content": "late", "status": "pending"}]}),
        );
        request.answer_bound_ms = Some(0);
        let fallback = fallback_key(&orch, &request).await;
        // A real dropped insert is stamped when it starts, before its bound.
        let stamped = chrono::Utc::now().timestamp_millis() - 1;

        // Hold the writer past the claim's (zero) bound; the row the dropped
        // insert would leave lands only after the claim has given up.
        let (held, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let holder = {
            let (db, held, release) = (db.clone(), held.clone(), release.clone());
            tokio::spawn(async move {
                db.exclusive(|_| {
                    let (held, release) = (held.clone(), release.clone());
                    Box::pin(async move {
                        held.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                })
                .await
                .unwrap();
            })
        };
        held.notified().await;
        let delivery = Delivery::new();
        let write = {
            let (orch, request) = (orch.clone(), request.clone());
            cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
                cairn_mcp::handlers::write::handle_write(&orch, &request).await
            }))
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        // Queued for the writer before the write's own todo insert, as the
        // dropped insert would have been.
        let landing = {
            let (db, request) = (db.clone(), request.clone());
            tokio::spawn(async move { seed_fallback_row(&db, fallback, &request, stamped).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        release.notify_one();
        holder.await.unwrap();
        let key = landing.await.unwrap();
        let answer = tokio::time::timeout(std::time::Duration::from_secs(30), write)
            .await
            .expect("the write finishes once the writer is free")
            .unwrap();

        assert!(answer.contains("\"applied\""), "{answer}");
        assert_eq!(todo_count(&db).await, "1", "{answer}");
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items, [ItemState::Applied]);
        // No answer time was left, so the seal was handed off rather than
        // held the answer: the answer names no record, and the detached seal
        // settles the row moments later.
        assert_eq!(snapshot.recorded_key, None, "{answer}");
        let settled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(row) = text(
                    &db,
                    &format!("SELECT report FROM write_replay_ledger WHERE tool_use_id = '{key}'"),
                )
                .await
                {
                    if !replay::is_pending(&row) {
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            settled.is_ok(),
            "the late row is settled, never left pending"
        );

        let reader = McpCallbackRequest {
            tool: "read".to_string(),
            ..request.clone()
        };
        let record =
            crate::read::produce_cairn_resource(&orch, &reader, "cairn:~/writes/cb-late").await;
        assert!(!record.failed, "{}", record.content);
        assert!(
            record.content.contains("\n\nsettled\n"),
            "{}",
            record.content
        );

        let mut retry = request.clone();
        retry.answer_bound_ms = Some(10_000);
        let started = std::time::Instant::now();
        let replayed = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cairn_mcp::handlers::write::handle_write(&orch, &retry),
        )
        .await
        .expect("the retransmission replays without waiting out its bound");
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(replayed.contains("\"applied\""), "{replayed}");
        assert_eq!(todo_count(&db).await, "1", "replayed, not applied again");
    }

    /// Put the thread run on its live turn `th-turn` and record that turn's
    /// assistant `write` call `id` with `input`, as the provider stream would.
    async fn thread_write_call(
        orch: &Orchestrator,
        db: &LocalDb,
        id: &str,
        input: serde_json::Value,
    ) {
        let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
            Some("s-th"),
            Some("j-th"),
        );
        handle.begin_turn("th-turn");
        orch.process_state
            .register_process("th-run".into(), handle)
            .unwrap();
        let data = serde_json::json!({"toolUses": [{"id": id, "name": "write", "input": input}]})
            .to_string();
        db.execute(
            "INSERT INTO events (id, run_id, turn_id, event_type, data, timestamp, sequence, created_at)
             VALUES (?1, 'th-run', 'th-turn', 'assistant', ?2, 1, 1, 1)",
            cairn_db::turso::params![id, data],
        )
        .await
        .unwrap();
    }

    /// Ask a blocking thread question, as a delivery carrying `carried`, and
    /// settle it by mooting. Returns the call the question's tool result will
    /// answer and the calls the write's replay ledger is keyed by.
    async fn blocking_thread_ask(
        orch: &Orchestrator,
        db: &LocalDb,
        carried: Option<&str>,
        payload: serde_json::Value,
    ) -> (Option<String>, Option<String>) {
        db.execute(
            "UPDATE jobs SET current_turn_id = 'th-turn' WHERE id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        let asking = {
            let (orch, carried) = (orch.clone(), carried.map(str::to_string));
            cairn_common::task::spawn(async move {
                write_as(
                    &orch,
                    "th-run",
                    carried.as_deref(),
                    THREAD_QUESTIONS,
                    "append",
                    payload,
                )
                .await
            })
        };
        for _ in 0..500 {
            if prompt_count(db).await == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let answers = text(db, "SELECT tool_use_id FROM prompts WHERE job_id = 'j-th'").await;
        db.execute(
            "UPDATE prompts SET turn_id = 'th-turn' WHERE job_id = 'j-th'",
            (),
        )
        .await
        .unwrap();
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        let report = tokio::time::timeout(std::time::Duration::from_secs(10), asking)
            .await
            .expect("the waiting call returns once the question moots")
            .unwrap();
        assert!(
            report.to_string().contains("questions/q-1"),
            "the question was asked: {report}"
        );
        let ledger = text(
            db,
            "SELECT group_concat(tool_use_id) FROM write_replay_ledger WHERE run_id = 'th-run'",
        )
        .await;
        (answers, ledger)
    }

    fn blocking_thread_question() -> serde_json::Value {
        let mut payload = thread_question(None, Some(merged(10)));
        payload["blocking"] = serde_json::json!(true);
        payload
    }

    /// When the carried id and the transcript disagree, the question's tool
    /// result answers the call the write's ledger row is keyed by.
    #[tokio::test]
    async fn a_blocking_question_answers_the_call_its_write_is_recorded_under() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let payload = blocking_thread_question();
        let input = one_change(THREAD_QUESTIONS, "append", payload.clone());
        thread_write_call(&orch, &db, "transcript-call", input).await;

        let (answers, ledger) =
            blocking_thread_ask(&orch, &db, Some("carried-call"), payload).await;

        assert_eq!(ledger.as_deref(), Some("transcript-call"));
        assert_eq!(answers, ledger, "one delivery, one identity");
    }

    /// A delivery that settled on no identity links its question to no call,
    /// even though another open `write` in the turn appends to the same
    /// collection and a looser match would have claimed it.
    #[tokio::test]
    async fn a_delivery_with_no_identity_links_its_question_to_no_call() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let payload = blocking_thread_question();
        let mut other = payload.clone();
        other["questions"][0]["question"] = serde_json::json!("A different question?");
        let input = one_change(THREAD_QUESTIONS, "append", other);
        thread_write_call(&orch, &db, "another-call", input).await;

        let (answers, ledger) = blocking_thread_ask(&orch, &db, None, payload).await;

        assert_eq!(ledger, None, "the delivery has no identity to record");
        assert_eq!(answers, None, "so its question answers no call");
    }

    /// A condition on a question whose asker's work ended clears; nothing is
    /// recorded or delivered to the ended job.
    #[tokio::test]
    async fn a_condition_clears_when_its_askers_job_has_ended() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, Some(merged(10)))).await;
        db.execute("UPDATE jobs SET status = 'complete' WHERE id = 'j-th'", ())
            .await
            .unwrap();
        db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i10'", ())
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(
            &orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        assert_eq!(
            text(&db, "SELECT fired_kind FROM ask_conditions")
                .await
                .as_deref(),
            Some("cleared")
        );
        assert_eq!(
            text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'").await,
            None
        );
        assert_eq!(
            text(&db, "SELECT id FROM queued_messages").await,
            None,
            "nothing is delivered to work that is over"
        );
    }

    #[tokio::test]
    async fn a_clock_moot_fires_on_time() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        let now = orch.services.clock.now();
        let due = now + 100;
        let at = chrono::DateTime::from_timestamp(due, 0)
            .unwrap()
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        thread_ask(
            &orch,
            &db,
            thread_question(
                None,
                Some(serde_json::json!([{"fact": "clock", "notBefore": at}])),
            ),
        )
        .await;
        assert_eq!(
            cairn_core::internal::execution::gates::sweep::next_gate_due_after(&orch, now).await,
            Some(due),
            "the sweep loop sleeps until the moot is due"
        );
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, due - 1)
            .await
            .unwrap();
        assert_eq!(
            text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'").await,
            None
        );
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, due)
            .await
            .unwrap();
        let stored = text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'")
            .await
            .expect("moot at its instant");
        assert!(stored.contains(r#""form":"moot""#), "{stored}");
    }

    /// Compact withdraws only what belonged to the killed session: a blocking
    /// question, never a non-blocking one.
    #[tokio::test]
    async fn compact_counts_only_blocking_questions_as_the_sessions_live_work() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, None)).await;
        db.execute(
            "INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background)
             VALUES ('p-blocking', 'th-run', 'j-th', '[{\"question\":\"Sign in?\"}]', 5, 'th-turn', 'q-9', 0)",
            (),
        )
        .await
        .unwrap();
        let live =
            cairn_core::internal::execution::operator_compact::LiveWork::for_job(&db, "j-th")
                .await
                .unwrap();
        assert_eq!(live.questions, vec!["p-blocking".to_string()]);
    }

    /// Stopping the work withdraws the blocking question its turn raised, and
    /// leaves a non-blocking one open for whoever continues the job.
    #[tokio::test]
    async fn stop_withdraws_blocking_questions_and_keeps_non_blocking_ones() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, None)).await;
        db.execute(
            "INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background)
             VALUES ('p-blocking', 'th-run', 'j-th', '[{\"question\":\"Sign in?\"}]', 5, 'th-turn', 'q-9', 0)",
            (),
        )
        .await
        .unwrap();
        let process_state = orch.process_state.clone();
        let withdrawn = db
            .write(|conn| {
                let process_state = process_state.clone();
                Box::pin(async move {
                    cairn_core::internal::authorization::prompts::withdraw_job_prompts_conn(
                        conn,
                        "j-th",
                        cairn_core::internal::authorization::handoff::WithdrawalCause::OperatorStop,
                        9,
                        &process_state,
                    )
                    .await
                    .map(|(withdrawn, _)| withdrawn)
                })
            })
            .await
            .unwrap();
        assert_eq!(withdrawn, 1);
        assert!(text(
            &db,
            "SELECT id FROM prompts WHERE id = 'p-blocking' AND withdrawn_at IS NOT NULL"
        )
        .await
        .is_some());
        assert!(
            text(
                &db,
                "SELECT id FROM prompts WHERE uri_segment = 'q-1' AND withdrawn_at IS NULL"
            )
            .await
            .is_some(),
            "the non-blocking question survives the stop"
        );
    }

    #[tokio::test]
    async fn a_foreclosed_moot_when_wakes_the_asker_once_and_the_question_stays_open() {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        seed_thread(&db).await;
        thread_ask(&orch, &db, thread_question(None, Some(merged(10)))).await;
        db.execute("UPDATE issues SET status = 'closed' WHERE id = 'i10'", ())
            .await
            .unwrap();
        let now = chrono::Utc::now().timestamp();
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, now)
            .await
            .unwrap();
        cairn_core::internal::execution::gates::sweep::sweep_at(&orch, now)
            .await
            .unwrap();
        let wakes = db
            .query_all(
                "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'th-run')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(wakes.len(), 1, "{wakes:?}");
        assert_eq!(
            text(&db, "SELECT response FROM prompts WHERE job_id = 'j-th'").await,
            None,
            "foreclosure does not moot the question"
        );
        assert_eq!(
            text(&db, "SELECT fired_kind FROM ask_conditions")
                .await
                .as_deref(),
            Some("foreclosed")
        );
    }

    #[tokio::test]
    async fn the_non_blocking_ask_is_spelled_blocking_false_and_only_a_workflow_keys_it_by_ordinal()
    {
        let (orch, db) = orch_with_db().await;
        seed(&db).await;
        let refused = |report: &serde_json::Value| report.to_string();
        let background = ask(
            &orch,
            "wf-run",
            "flow",
            serde_json::json!({"questions": questions(), "background": true}),
        )
        .await;
        assert!(
            refused(&background)
                .contains("Adjusted: `payload.background` `true` \u{2192} `blocking: false`")
                && background.to_string().contains("\"blocking\":false"),
            "background:true asks without waiting and says so: {background}"
        );
        let contradicted = ask(
            &orch,
            "wf-run",
            "flow",
            serde_json::json!({"questions": questions(), "background": true, "blocking": true}),
        )
        .await;
        assert!(
            refused(&contradicted).contains("say opposite things"),
            "{contradicted}"
        );
        let blocking_ordinal = ask(
            &orch,
            "wf-run",
            "flow",
            serde_json::json!({"questions": questions(), "ordinal": 0, "blocking": true}),
        )
        .await;
        assert!(
            refused(&blocking_ordinal).contains("cannot be given with blocking: true"),
            "{blocking_ordinal}"
        );
        let agent_ordinal = ask(
            &orch,
            "ag-run",
            "agent",
            serde_json::json!({"questions": questions(), "blocking": false, "ordinal": 0}),
        )
        .await;
        assert!(
            refused(&agent_ordinal).contains("only a workflow node keys its asks by one"),
            "{agent_ordinal}"
        );
        let two_recommended = ask(
            &orch,
            "ag-run",
            "agent",
            serde_json::json!({"blocking": false, "questions": [{
                "question": "Engine?", "header": null,
                "options": [
                    {"label": "vLLM", "description": "", "recommended": true},
                    {"label": "llama.cpp", "description": "", "recommended": true}
                ]
            }]}),
        )
        .await;
        assert!(
            refused(&two_recommended).contains("recommends 2 options"),
            "{two_recommended}"
        );
        assert_eq!(
            prompt_count(&db).await,
            1,
            "only the background:true ask was recorded; every refused one wrote nothing"
        );
    }
}

#[cfg(test)]
mod blocking_group_tests {
    use super::*;

    #[test]
    fn an_unscoped_carried_id_cannot_link_blocking_effects() {
        let mut request = McpCallbackRequest {
            tool_use_id: Some("asserted-id".into()),
            ..Default::default()
        };
        assert_eq!(delivery_tool_use_id(&request), None);
        request.run_id = Some("authenticated-run".into());
        assert_eq!(delivery_tool_use_id(&request), Some("asserted-id"));
    }
    use cairn_core::internal::callback::types::ChangeMode;
    use cairn_core::internal::resource_support::blocking::{
        blocking_append_kind, validate_blocking_group,
    };

    fn append(target: &str) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode: ChangeMode::Append,
            payload: None,
        }
    }

    /// Every blocking collection classifies the same from a node's address and
    /// from a thread's.
    ///
    /// Driven by one list per kind rather than a case per address. The thread
    /// arms used to be written out by hand beside the node ones, and only
    /// `tasks` and `questions` ever got one — a thread session's `calls` append
    /// was silently not a blocking append, so it would have been applied as an
    /// ordinary write and never suspended the caller. A hand-written pair list
    /// cannot fail when half of it is missing; this one can.
    #[test]
    fn classifies_blocking_appends_at_node_and_thread_addresses() {
        for (segment, kind) in [
            ("tasks", BlockingKind::Tasks),
            ("calls", BlockingKind::Calls),
            ("questions", BlockingKind::Questions),
        ] {
            for prefix in [
                "cairn://p/cairn/1/1/builder",
                "cairn://p/cairn/design-review",
            ] {
                let target = format!("{prefix}/{segment}");
                assert_eq!(
                    blocking_append_kind(&append(&target)),
                    Some(kind),
                    "{target} must be a blocking {kind:?} append"
                );
            }
        }
        // Non-collection or non-append targets are not blocking.
        assert_eq!(
            blocking_append_kind(&append("cairn://p/cairn/1/messages")),
            None
        );
        assert_eq!(
            blocking_append_kind(&append("cairn://p/cairn/design-review/messages")),
            None
        );
        let mut create = append("cairn://p/cairn/1/1/builder/tasks");
        create.mode = ChangeMode::Create;
        assert_eq!(blocking_append_kind(&create), None);
    }

    fn filing(payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            payload: Some(payload),
            ..append("cairn://requests")
        }
    }

    /// A filing blocks only when its call waits: by default for
    /// `fenced_command`, never for a `wait:false` filing (which returns at
    /// once through the ordinary dispatcher), and never for a malformed flag,
    /// which that dispatcher refuses by name.
    #[test]
    fn a_request_filing_blocks_only_when_its_call_waits() {
        use serde_json::json;
        let fenced = json!({"kind":"fenced_command","rationale":"r"});
        assert_eq!(
            blocking_append_kind(&filing(fenced.clone())),
            Some(BlockingKind::Requests)
        );
        let mut immediate = fenced.clone();
        immediate["wait"] = json!(false);
        assert_eq!(blocking_append_kind(&filing(immediate)), None);
        let mut malformed = fenced;
        malformed["wait"] = json!("soon");
        assert_eq!(blocking_append_kind(&filing(malformed)), None);
        let two = vec![
            filing(json!({"kind":"fenced_command","rationale":"a"})),
            filing(json!({"kind":"fenced_command","rationale":"b"})),
        ];
        assert!(validate_blocking_group(&two, &[0, 1]).is_err());
        let mixed = vec![
            filing(json!({"kind":"fenced_command","rationale":"a"})),
            append("cairn://p/cairn/1/1/builder/questions"),
        ];
        assert!(validate_blocking_group(&mixed, &[0, 1]).is_err());
    }

    #[test]
    fn validates_group_combinations() {
        let tasks = vec![
            append("cairn://p/cairn/1/1/builder/tasks"),
            append("cairn://p/cairn/1/1/builder/tasks"),
        ];
        assert_eq!(
            validate_blocking_group(&tasks, &[0, 1]).unwrap(),
            Some(BlockingKind::Tasks)
        );

        let question = vec![append("cairn://p/cairn/1/1/builder/questions")];
        assert_eq!(
            validate_blocking_group(&question, &[0]).unwrap(),
            Some(BlockingKind::Questions)
        );

        let mixed = vec![
            append("cairn://p/cairn/1/1/builder/tasks"),
            append("cairn://p/cairn/1/1/builder/questions"),
        ];
        assert!(validate_blocking_group(&mixed, &[0, 1]).is_err());

        let two_questions = vec![
            append("cairn://p/cairn/1/1/builder/questions"),
            append("cairn://p/cairn/1/1/builder/questions"),
        ];
        assert!(validate_blocking_group(&two_questions, &[0, 1]).is_err());

        assert_eq!(validate_blocking_group(&[], &[]).unwrap(), None);
    }

    fn task_payload(description: &str, prompt: &str) -> TaskPayload {
        TaskPayload {
            description: description.to_string(),
            prompt: prompt.to_string(),
            subagent_type: "Explore".to_string(),
            models: None,
            run_in_background: None,
            session: None,
            task_index: None,
            output_schema: None,
        }
    }

    /// A task or call that still names a retired model key is refused with
    /// what replaced it, and so is an empty allotment.
    #[test]
    fn retired_model_keys_in_a_payload_are_refused_with_the_instruction() {
        use cairn_core::internal::callback::types::model_keys_problem;
        for key in ["tier", "model", "backend", "backendPreference"] {
            model_keys_problem(&serde_json::json!({
                "subagentType": "Explore", "prompt": "p", key: "lg"
            }))
            .unwrap_or_else(|| panic!("{key} is refused"));
        }
        assert!(model_keys_problem(&serde_json::json!({"models": []}))
            .unwrap()
            .contains("empty"));
        assert_eq!(
            model_keys_problem(&serde_json::json!({"models": ["sm", "claude/opus"]})),
            None
        );
        let task: TaskPayload = serde_json::from_value(serde_json::json!({
            "description": "d", "prompt": "p", "subagentType": "Explore", "models": ["sm"]
        }))
        .unwrap();
        assert_eq!(
            delegated_task_payload(task).models,
            Some(vec![cairn_config::allotment::AllotmentEntry::Pool(
                "sm".into()
            )])
        );
    }

    #[test]
    fn validate_blocking_group_calls_only_and_mixes() {
        let calls = vec![
            append("cairn://p/cairn/1/1/builder/calls"),
            append("cairn://p/cairn/1/1/builder/calls"),
        ];
        assert_eq!(
            validate_blocking_group(&calls, &[0, 1]).unwrap(),
            Some(BlockingKind::Calls)
        );

        // Mixing calls with tasks or questions is rejected.
        let call_task = vec![
            append("cairn://p/cairn/1/1/builder/calls"),
            append("cairn://p/cairn/1/1/builder/tasks"),
        ];
        assert!(validate_blocking_group(&call_task, &[0, 1]).is_err());
    }

    #[test]
    fn cross_node_append_rejects_output_schema() {
        // No schema -> no rejection.
        let mut task = task_payload("rescue", "finish it");
        assert!(reject_cross_node_output_schema(std::slice::from_ref(&task)).is_none());
        // A schema on the cross-node route is rejected with a clear error naming
        // the limitation, rather than silently dropped.
        task.output_schema = Some(cairn_core::models::OutputSchema::Preset(
            "review".to_string(),
        ));
        reject_cross_node_output_schema(std::slice::from_ref(&task))
            .expect("schema on cross-node append is rejected");
    }

    #[test]
    fn classify_task_route_partitions_self_cross_and_mixed() {
        // An empty batch defers to the self pipeline (no-op).
        assert_eq!(classify_task_route("job-self", &[]), TaskRoute::SelfNode);
    }

    #[test]
    fn node_tasks_coords_extracts_addressed_node() {
        // Query strings on the target do not break extraction.
        assert_eq!(
            node_tasks_coords("cairn://p/cairn/42/2/planner/tasks?limit=5"),
            Some(("cairn".to_string(), 42, 2, "planner".to_string(), None))
        );
        // A task's own collection names the task path that owns it.
        assert_eq!(
            node_tasks_coords("cairn://p/cairn/42/2/planner/task/probe/task/deep/tasks"),
            Some((
                "cairn".to_string(),
                42,
                2,
                "planner".to_string(),
                Some("probe/task/deep".to_string())
            ))
        );
        // Non-tasks targets yield no coordinates.
        assert_eq!(
            node_tasks_coords("cairn://p/cairn/1/1/builder/questions"),
            None
        );
    }

    /// Seed a minimal project/issue/execution with two sibling node jobs
    /// (`builder`, `coordinator`) and a live run on the coordinator (the caller),
    /// then assert that resolving a tasks URI addressed to *another* node yields
    /// that node's job — not the caller's. This is the behavioral pin for the
    /// cross-node fix: the spawn lands under the addressed node, so it inherits
    /// that node's worktree and lists in its tasks collection.
    #[tokio::test]
    async fn resolve_task_routing_addresses_target_node_not_caller() {
        async fn exec(db: &LocalDb, sql: &'static str) {
            db.write(|conn| {
                Box::pin(async move {
                    conn.execute(sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }

        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("blocking-routing.db"))
            .await
            .unwrap();

        exec(
            &db,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1', 'default', 'Test', 'mcp', '/tmp/repo', 1, 1)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1', 'proj-1', 1, 'T', 'active', 1, 1)",
        )
        .await;
        exec(
            &db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe', 'issue-1', 'proj-1', 'running', 1, 1)",
        )
        .await;
        // Target node carries the durable branch the cross-node child inherits.
        exec(
            &db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
             VALUES ('job-builder', 'exec-1', 'issue-1', 'proj-1', 'Builder', 'running', 1, 1, 'builder', 'agent/builder')",
        )
        .await;
        // Caller node.
        exec(
            &db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
             VALUES ('job-coord', 'exec-1', 'issue-1', 'proj-1', 'Coordinator', 'running', 1, 1, 'coordinator', 'agent/coordinator')",
        )
        .await;
        exec(
            &db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-coord', 'job-coord', 'issue-1', 1, 1)",
        )
        .await;

        let builder = node_tasks_coords("cairn://p/mcp/1/1/builder/tasks").unwrap();
        let coordinator = node_tasks_coords("cairn://p/mcp/1/1/coordinator/tasks").unwrap();

        // Cross-node: the builder URI, issued by the coordinator caller, resolves
        // to the BUILDER's job (the fix) and routes cross-node — i.e. it would
        // spawn under the builder, inheriting its branch coordinate, not the caller's.
        let cross = resolve_task_routing(&db, "run-coord", std::slice::from_ref(&builder))
            .await
            .unwrap();
        assert_eq!(cross.target_job_ids, vec!["job-builder".to_string()]);
        assert_eq!(cross.route, TaskRoute::CrossNode);

        // Self: the coordinator URI resolves back to the caller's own job, so the
        // existing delegated pipeline handles it unchanged.
        let self_route = resolve_task_routing(&db, "run-coord", std::slice::from_ref(&coordinator))
            .await
            .unwrap();
        assert_eq!(self_route.target_job_ids, vec!["job-coord".to_string()]);
        assert_eq!(self_route.route, TaskRoute::SelfNode);

        // Mixed self + cross-node in one batch is rejected.
        let mixed = resolve_task_routing(&db, "run-coord", &[coordinator.clone(), builder.clone()])
            .await
            .unwrap();
        assert_eq!(mixed.route, TaskRoute::Mixed);

        // A nonexistent target surfaces a clear error rather than a silent
        // fallback to the caller's node.
        let ghost = node_tasks_coords("cairn://p/mcp/1/1/ghost/tasks").unwrap();
        resolve_task_routing(&db, "run-coord", std::slice::from_ref(&ghost))
            .await
            .unwrap_err();

        // A thread session remains the caller after its mutable name changes. The
        // write handler resolves `cairn:~/tasks` to this new canonical address;
        // routing must then resolve that address back to the existing session job.
        for sql in [
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at) VALUES ('thread-1', 'proj-1', 'channels-old', 'active', 'none', 1, 1)",
            "INSERT INTO jobs(id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('job-thread', 'thread-1', 'proj-1', 'thread', 'thread', 'running', 1, 1, 'thread')",
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) VALUES ('run-thread', 'proj-1', 'job-thread', 'live', 1, 1)",
            "UPDATE threads SET name='channels' WHERE id='thread-1'",
        ] {
            exec(&db, sql).await;
        }
        let renamed = node_tasks_coords("cairn://p/mcp/channels/tasks").unwrap();
        let renamed_route = resolve_task_routing(&db, "run-thread", &[renamed])
            .await
            .unwrap();
        assert_eq!(renamed_route.target_job_ids, vec!["job-thread".to_string()]);
        assert_eq!(renamed_route.route, TaskRoute::SelfNode);

        // A sub-agent task's `cairn:~/tasks` is its own collection. Appended by
        // the task's run it resolves to the TASK's job and routes self, so the
        // grandchild spawns under the task through the canonical pipeline; a
        // nested task resolves by its whole task path.
        for sql in [
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('job-probe', 'exec-1', 'issue-1', 'proj-1', 'job-builder', 'probe', 'running', 1, 1, 'probe')",
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at) VALUES ('run-probe', 'job-probe', 'issue-1', 1, 1)",
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('job-deep', 'exec-1', 'issue-1', 'proj-1', 'job-probe', 'deep', 'running', 1, 1, 'deep')",
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at) VALUES ('run-deep', 'job-deep', 'issue-1', 1, 1)",
        ] {
            exec(&db, sql).await;
        }
        let probe = node_tasks_coords("cairn://p/mcp/1/1/builder/task/probe/tasks").unwrap();
        let task_route = resolve_task_routing(&db, "run-probe", std::slice::from_ref(&probe))
            .await
            .unwrap();
        assert_eq!(task_route.target_job_ids, vec!["job-probe".to_string()]);
        assert_eq!(task_route.route, TaskRoute::SelfNode);
        let deep =
            node_tasks_coords("cairn://p/mcp/1/1/builder/task/probe/task/deep/tasks").unwrap();
        let deep_route = resolve_task_routing(&db, "run-deep", std::slice::from_ref(&deep))
            .await
            .unwrap();
        assert_eq!(deep_route.target_job_ids, vec!["job-deep".to_string()]);
        assert_eq!(deep_route.route, TaskRoute::SelfNode);
        // The same deep collection addressed by its parent task is cross-node.
        let parent_into_child = resolve_task_routing(&db, "run-probe", std::slice::from_ref(&deep))
            .await
            .unwrap();
        assert_eq!(parent_into_child.route, TaskRoute::CrossNode);
    }
}
