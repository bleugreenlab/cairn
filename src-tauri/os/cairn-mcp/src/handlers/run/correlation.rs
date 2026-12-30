use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::detached;
use cairn_core::internal::runs::batches::types::RunPayload;
use cairn_core::internal::runs::tool_use_correlation::Claim;
use cairn_core_base::storage::RowExt as _;

pub(super) async fn run_transcript_event_uri(
    db: &cairn_core_base::storage::LocalDb,
    context: &cairn_core_base::run_context::RunContext,
    tool_use_id: &str,
) -> Option<String> {
    let tool_use_id = tool_use_id.to_string();
    let run_id = context.run_id.clone();
    let sequence = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sequence, data FROM events WHERE run_id = ?1 AND event_type = 'assistant' ORDER BY sequence DESC LIMIT 8",
                        (run_id.as_str(),),
                    )
                    .await?;
                let mut matched = None;
                while let Some(row) = rows.next().await? {
                    let Ok(value) = serde_json::from_str::<serde_json::Value>(&row.text(1)?) else { continue };
                    let contains = value.get("toolUses").and_then(|value| value.as_array()).is_some_and(|tools| {
                        tools.iter().any(|tool| tool.get("id").or_else(|| tool.get("toolUseId")).and_then(|value| value.as_str()) == Some(tool_use_id.as_str()))
                    });
                    if contains {
                        if matched.is_some() { return Ok(None); }
                        matched = Some(row.i64(0)? as i32);
                    }
                }
                Ok(matched)
            })
        })
        .await
        .ok()
        .flatten()?;
    cairn_core::internal::messages::transcript::build_current_event_uri(
        db,
        &context.run_id,
        sequence,
    )
    .await
}

pub(super) async fn correlate_batch_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<McpCallbackRequest> {
    if request.tool_use_id.is_some() || !request.is_model_facing() {
        return None;
    }
    let (context, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let turn_id =
        cairn_core::internal::runs::durable_suspend::suspending_turn_id(orch, &db, &context.run_id)
            .await?;
    let Claim::One(id) =
        claim_batch_tool_use_id(&db, &context.run_id, &turn_id, &request.payload).await
    else {
        return None;
    };
    // WHY: the stream, the ledger, the outer wait and fence permissions all key on this provider
    // id, so it is fixed before any item runs.
    let mut request = request.clone();
    request.tool_use_id = Some(id);
    Some(request)
}

pub(in crate::handlers) async fn claim_batch_tool_use_id(
    db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    turn_id: &str,
    payload: &serde_json::Value,
) -> Claim {
    let Some(expected) = batch_identity(payload) else {
        return Claim::None;
    };
    cairn_core::internal::runs::tool_use_correlation::claim_tool_use_id(
        db,
        run_id,
        turn_id,
        |name, input| is_this_batchs_call(name, input, &expected),
    )
    .await
}

pub(super) fn is_this_batchs_call(
    name: &str,
    input: &serde_json::Value,
    expected: &serde_json::Value,
) -> bool {
    (name == "run" || name.ends_with("__run"))
        && batch_identity(input).is_some_and(|identity| &identity == expected)
}

pub(super) fn batch_identity(input: &serde_json::Value) -> Option<serde_json::Value> {
    let (normalized, _) = cairn_common::run_grammar::normalize_run_input(input).ok()?;
    if normalized.get("from").is_some() {
        let mut identity = normalized;
        identity
            .as_object_mut()?
            .remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);
        return Some(identity);
    }
    let payload = serde_json::from_value::<RunPayload>(normalized).ok()?;
    serde_json::to_value(payload).ok()
}

const BATCH_LABEL_MAX_CHARS: usize = 60;

pub(super) fn batch_label(payload: &serde_json::Value) -> Option<String> {
    let parsed = serde_json::from_value::<RunPayload>(payload.clone()).ok()?;
    let item = parsed.commands.first()?;
    let raw = item
        .description
        .as_deref()
        .or(item.command.as_deref())
        .or(item.target.as_deref())
        .or(item.interpreter.as_deref())?;
    let first_line = raw.lines().next().unwrap_or(raw).trim();
    if first_line.is_empty() {
        return None;
    }
    if first_line.chars().count() <= BATCH_LABEL_MAX_CHARS {
        return Some(first_line.to_string());
    }
    let head: String = first_line
        .chars()
        .take(BATCH_LABEL_MAX_CHARS - 1)
        .collect::<String>()
        .trim_end()
        .to_string();
    Some(format!("{head}\u{2026}"))
}

pub(crate) const RUN_BATCH_ALREADY_RUNNING: &str = "This batch is already running for this turn; its result resumes this turn when it settles. Nothing new was started.";

pub(super) async fn reissue_refusal(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<String> {
    request.run_id.as_ref()?;
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let expected = batch_identity(&request.payload)?;
    let expected_text = expected.to_string();
    if let Some(twin) = detached::running_for_job(&db, &ctx.job_id)
        .await
        .ok()?
        .into_iter()
        .find(|batch| batch.identity.as_deref() == Some(expected_text.as_str()))
    {
        log::info!(
            "refusing a reissued run batch for run {}: its identical predecessor {} is still running detached",
            ctx.run_id,
            twin.request_id
        );
        if twin.reason == detached::INLINE_CAPTURE {
            return Some(format!(
                "This batch is already in flight as `{}`; its call still owns delivery of the result. Nothing new was started. Do not re-run it: `{}` shows where it stands and its whole lifecycle. {}",
                twin.handle(),
                twin.handle(),
                detached::wait_line(&twin.handle()),
            ));
        }
        return Some(detached::reissue_refusal_text(
            &twin.handle(),
            &detached::live_state(orch, &twin),
        ));
    }
    let turn_id =
        cairn_core::internal::runs::durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id)
            .await?;
    let (run_id, turn) = (ctx.run_id.clone(), turn_id.clone());
    let calls: Vec<String> = db
        .read(|c| {
            let (run_id, turn) = (run_id.clone(), turn.clone());
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT tool_use_id FROM agent_waits WHERE run_id=?1 AND predecessor_turn_id=?2 \
                         AND state IN ('pending','resolving') \
                         AND json_extract(condition_json,'$.kind')='run_batch'",
                        cairn_db::turso::params![run_id, turn],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.text(0)?);
                }
                Ok(out)
            })
        })
        .await
        .ok()?;
    for call in calls {
        let input = cairn_core::internal::runs::tool_use_correlation::recorded_input(
            &db,
            &ctx.run_id,
            &turn_id,
            &call,
        )
        .await;
        if input.as_ref().and_then(batch_identity).as_ref() == Some(&expected) {
            log::info!(
                "refusing a reissued run batch for run {}: its identical predecessor {call} is still running",
                ctx.run_id
            );
            return Some(RUN_BATCH_ALREADY_RUNNING.to_string());
        }
    }
    None
}
